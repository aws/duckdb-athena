// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <stdexcept>
#include <thread>

#include "diagnostics/log.hpp"
#include "fixture.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

string PopString(HttpChunkQueue& queue, idx_t len, const HttpChunkQueue::InterruptCheck& check = nullptr) {
  string out(len, '\0');
  auto got = queue.Pop(&out[0], len, check);
  out.resize(got);
  return out;
}

void PushString(HttpChunkQueue& queue, const string& data) { queue.Push(data.data(), data.size()); }

}

FED_TEST(UnwrapReturnsRawWithoutField) {
  CheckEq(UnwrapSerializedException("plain message"), "plain message", "no exception_message field: unchanged");
  CheckEq(UnwrapSerializedException(""), "", "empty input: unchanged");
}

FED_TEST(UnwrapExtractsMessage) {
  CheckEq(UnwrapSerializedException("{\"exception_type\":\"IO\",\"exception_message\":\"disk on fire\"}"),
          "disk on fire", "compact envelope unwrapped");
  CheckEq(UnwrapSerializedException("{\"exception_message\" : \"spaced out\", \"x\":1}"), "spaced out",
          "loose spacing around the colon still unwrapped");
  CheckEq(UnwrapSerializedException("{\"exception_message\":\"say \\\"hi\\\" to C:\\\\tmp\"}"), "say \"hi\" to C:\\tmp",
          "escaped quote and backslash undone");
  CheckEq(UnwrapSerializedException("{\"exception_message\":\"line\\nbreak\\ttab\\rret\\/slash\"}"),
          "line\nbreak\ttab\rret/slash", "the whitespace and slash escapes are decoded as the serializer wrote them");
  CheckEq(UnwrapSerializedException("{\"exception_message\":\"bell\\u0007 form\\f back\\b\"}"), "bell\a form\f back\b",
          "the control-byte escapes the serializer writes are decoded too");
  const string unterminated = "{\"exception_message\":\"unterminated";
  CheckEq(UnwrapSerializedException(unterminated), unterminated,
          "a cut envelope is not JSON and is returned whole, never a half-decoded value");
  const string trailing = "{\"exception_message\":\"trailing\\";
  CheckEq(UnwrapSerializedException(trailing), trailing, "a lone trailing backslash is a cut envelope too");
  const string null_value = "{\"exception_type\":\"IO\",\"exception_message\":null}";
  CheckEq(UnwrapSerializedException(null_value), "null", "a non-string value reads as the serializer's text");
  const string key_only = "{\"exception_message\"";
  CheckEq(UnwrapSerializedException(key_only), key_only, "a key without a value is not JSON");
}

FED_TEST(UnwrapEmptyMessageFallsBackToRaw) {
  const string empty = "{\"exception_message\":\"\"}";
  CheckEq(UnwrapSerializedException(empty), empty, "empty message value: the raw envelope is returned");
  const string bare = "tail exception_message";
  CheckEq(UnwrapSerializedException(bare), bare, "field name at the very end: raw returned");
}

FED_TEST(UnwrapOnlyMatchesTheKey) {
  const string mention = "remote said: missing exception_message in reply";
  CheckEq(UnwrapSerializedException(mention), mention, "a diagnostic mentioning the word is not truncated");
  const string quoted = "error: \"exception_message\" was not set";
  CheckEq(UnwrapSerializedException(quoted), quoted, "the quoted word without ':' and a value is not a key");
  const string embedded = "note \"exception_message\" absent; {\"exception_message\":\"real\"}";
  CheckEq(UnwrapSerializedException(embedded), embedded,
          "an envelope after other text is not a JSON document and stays whole: every site unwraps before composing");
}

FED_TEST(CheckInterruptNullContextIsNone) {
  Check(FederationCheckInterrupt(nullptr) == FederationInterrupt::NONE, "null context never interrupted");
}

FED_TEST(CheckInterruptUserAndDeadline) {
  FedTestDB t;
  auto& context = t.Context();
  Check(FederationCheckInterrupt(&context) == FederationInterrupt::NONE, "idle context: none");

  context.Interrupt();
  Check(FederationCheckInterrupt(&context) == FederationInterrupt::USER, "interrupted context: user");
  context.ClearInterrupt();

  context.query_deadline = optional_idx(0);
  Check(FederationCheckInterrupt(&context) == FederationInterrupt::DEADLINE, "deadline in the past: deadline");
  context.query_deadline = optional_idx(NumericLimits<idx_t>::Maximum() - 1);
  Check(FederationCheckInterrupt(&context) == FederationInterrupt::NONE, "deadline far in the future: none");
  context.query_deadline = optional_idx();
}

FED_TEST(ThrowInterruptByKind) {
  CheckNoThrow([] { FederationThrowInterrupt(FederationInterrupt::NONE); }, "NONE does not throw");
  CheckThrows([] { FederationThrowInterrupt(FederationInterrupt::USER); }, "Interrupted",
              "USER throws the plain interrupt");
  CheckThrows([] { FederationThrowInterrupt(FederationInterrupt::DEADLINE); }, "Query exceeded maximum execution time",
              "DEADLINE throws core's timeout wording");
  try {
    FederationThrowInterrupt(FederationInterrupt::DEADLINE);
  } catch (InterruptException&) {
    Check(true, "DEADLINE is an InterruptException");
  } catch (std::exception&) {
    Check(false, "DEADLINE threw a different exception type");
  }
}

FED_TEST(ThrowIfInterruptedFollowsTheContext) {
  CheckNoThrow([] { FederationThrowIfInterrupted(nullptr); }, "a null context never throws");
  FedTestDB t;
  auto& context = t.Context();
  CheckNoThrow([&] { FederationThrowIfInterrupted(&context); }, "an idle context does not throw");
  context.Interrupt();
  try {
    FederationThrowIfInterrupted(&context);
    Check(false, "an interrupted context throws");
  } catch (InterruptException&) {
    Check(true, "an interrupted context throws an InterruptException");
  } catch (std::exception&) {
    Check(false, "an interrupted context threw a different exception type");
  }
  context.ClearInterrupt();
  CheckNoThrow([&] { FederationThrowIfInterrupted(&context); }, "a cleared interrupt no longer throws");
  context.query_deadline = optional_idx(0);
  CheckThrows([&] { FederationThrowIfInterrupted(&context); }, "Query exceeded maximum execution time",
              "a passed deadline throws core's timeout wording");
  context.query_deadline = optional_idx();
}

FED_TEST(QueuePushPopAcrossChunks) {
  HttpChunkQueue queue(1024, 0, 0);
  Check(queue.Push("ignored", 0), "zero-length push accepted");
  PushString(queue, "abc");
  PushString(queue, "defgh");
  CheckEq(PopString(queue, 2), "ab", "partial read of the first chunk");
  CheckEq(PopString(queue, 4), "cdef", "read spanning two chunks");
  Check(queue.TotalBytes() == 8, "total bytes counts every pushed byte");
  Check(queue.PeakQueuedBytes() == 8, "peak queued is the high-water mark");
  queue.SetDone();
  CheckEq(PopString(queue, 10), "gh", "short read only at end of stream");
  CheckEq(PopString(queue, 10), "", "empty read after the end");
  CheckEq(queue.Error(), "", "no error on a clean stream");
  Check(!queue.WasCancelled(), "not cancelled");
}

FED_TEST(QueueErrorIsThrownAndFirstWins) {
  HttpChunkQueue queue(1024, 0, 0);
  PushString(queue, "data");
  queue.SetError({FederationOperation::RESULT, "first failure"});
  queue.SetError({FederationOperation::REQUEST, "second failure"});
  CheckEq(queue.Error(), "Athena result: first failure", "the first error is kept, led by its operation");
  CheckThrows([&] { PopString(queue, 4); }, "first failure", "pop rethrows the error even with data queued");
  bool threw = false;
  try {
    PopString(queue, 4);
  } catch (std::exception& ex) {
    threw = true;
    CheckEq(FederationNestedMessage(ex), "first failure", "the thrown failure carries its detail without the lead");
    Check(FederationNestedFailure(ex).operation == FederationOperation::RESULT, "and its operation");
  }
  Check(threw, "the queued failure is thrown");
  CheckThrows([&] { queue.WaitForCompletion(nullptr); }, "first failure", "completion throws the error");
}

FED_TEST(QueueCapturedFaultKeepsItsClassAndWords) {
  HttpChunkQueue queue(1024, 0, 0);
  PushString(queue, "data");
  queue.SetError(std::make_exception_ptr(InternalException("fedtest: engine fault on the reader thread")));
  queue.SetError(std::make_exception_ptr(IOException("a later failure")));
  CheckEq(queue.Error(), "fedtest: engine fault on the reader thread", "the first capture's words are kept");
  CheckEq(TypeOf([&] { PopString(queue, 4); }), "INTERNAL", "pop rethrows the captured fault as itself");
  CheckThrows([&] { PopString(queue, 4); }, "fedtest: engine fault on the reader thread", "with its words");
  CheckEq(TypeOf([&] { queue.WaitForCompletion(nullptr); }), "INTERNAL", "so does the completion wait");
}

FED_TEST(QueueCapturedPlainFailureStaysAnIoError) {
  HttpChunkQueue queue(1024, 0, 0);
  queue.SetError(std::make_exception_ptr(InvalidInputException("fedtest: plain failure on the reader thread")));
  CheckEq(TypeOf([&] { PopString(queue, 1); }), "IO", "a captured non-fatal failure is reported as the IO error it is");
  CheckThrows([&] { PopString(queue, 1); }, "fedtest: plain failure on the reader thread", "with its words");
  HttpChunkQueue other(1024, 0, 0);
  try {
    throw 42;
  } catch (...) {
    other.SetError(std::current_exception());
  }
  CheckEq(other.Error(), "Athena result: the streaming reader stopped without a message",
          "a non-std throw is reported generically");
  CheckEq(TypeOf([&] { PopString(other, 1); }), "IO", "and is reported as an IO error");
  HttpChunkQueue wordless(1024, 0, 0);
  wordless.SetError(std::make_exception_ptr(std::runtime_error("")));
  CheckEq(wordless.Error(), "Athena result: the streaming reader stopped without a message",
          "a capture without words is still a failure");
  CheckEq(TypeOf([&] { PopString(wordless, 1); }), "IO", "and the stream does not end as if complete");
  HttpChunkQueue foreign(1024, 0, 0);
  foreign.SetError(std::exception_ptr());
  CheckEq(foreign.Error(), "Athena result: the streaming reader stopped without a message",
          "a null capture, what current_exception gives for a foreign unwind, is a failure too");
  CheckEq(TypeOf([&] { PopString(foreign, 1); }), "IO", "and is reported as an IO error");
}

FED_TEST(QueueCancelStopsProducerAndEndsConsumer) {
  HttpChunkQueue queue(1024, 0, 0);
  PushString(queue, "xy");
  queue.Cancel();
  Check(queue.WasCancelled(), "cancel recorded");
  Check(!queue.Push("z", 1), "push after cancel is refused");
  CheckEq(PopString(queue, 10), "xy", "already queued bytes still drain");
  CheckEq(PopString(queue, 10), "", "then end of stream");
  CheckNoThrow([&] { queue.WaitForCompletion(nullptr); }, "a bare cancel carries no error");
  Check(!queue.WaitForRoom(nullptr), "wait for room reports the cancel");
}

FED_TEST(QueueVolumeBackstop) {
  HttpChunkQueue queue(1024, 10, 0);
  Check(queue.Push("0123456789", 10), "exactly the ceiling is accepted");
  Check(!queue.Push("x", 1), "one byte over the ceiling is refused");
  Check(queue.WasCancelled(), "the backstop cancels the queue");
  Check(Contains(queue.Error(), "fragment exceeded 10 bytes"), "error names the ceiling: " + queue.Error());
  Check(Contains(queue.Error(), "athena_max_fragment_bytes"), "error names the setting");
  Check(Contains(queue.Error(), "1024 bytes of transport memory in flight"), "error names the in-flight bound");
  CheckThrows([&] { PopString(queue, 4); }, "fragment exceeded 10 bytes", "pop throws the backstop error");
}

FED_TEST(QueueBackpressureBlocksProducerUntilPop) {
  HttpChunkQueue queue(4, 0, 0);
  std::atomic<int> pushed{0};
  std::thread producer([&] {
    for (int i = 0; i < 4; i++) {
      queue.Push("abcd", 4);
      pushed++;
    }
    queue.SetDone();
  });
  string all;
  for (;;) {
    auto piece = PopString(queue, 3);
    all += piece;
    if (piece.size() < 3) {
      break;
    }
  }
  producer.join();
  CheckEq(all, "abcdabcdabcdabcd", "every byte arrives in order through a full queue");
  Check(pushed.load() == 4, "producer finished");
  Check(queue.PeakQueuedBytes() <= 7, "queue never held much more than its bound");
}

FED_TEST(QueueRaiseMaxBytesReleasesProducer) {
  HttpChunkQueue queue(4, 0, 0);
  PushString(queue, "abcd");
  queue.RaiseMaxBytes(2);
  std::thread producer([&] { PushString(queue, "efgh"); });
  queue.RaiseMaxBytes(1024);
  producer.join();
  Check(queue.PeakQueuedBytes() == 8, "raised bound let the second chunk queue without a pop");
  queue.SetDone();
  CheckEq(PopString(queue, 100), "abcdefgh", "both chunks readable");
}

FED_TEST(QueueFinishConsumingDropsBufferedAndLaterBytes) {
  HttpChunkQueue queue(4, 0, 0);
  PushString(queue, "abcd");
  queue.FinishConsuming();
  Check(queue.Push("efgh", 4), "push after the consumer finished is accepted");
  Check(queue.TotalBytes() == 8, "but still counted toward the total");
  Check(queue.WaitForRoom(nullptr), "room is reported once the consumer finished");
  queue.SetDone();
  CheckEq(PopString(queue, 10), "", "nothing left queued");
  CheckNoThrow([&] { queue.WaitForCompletion(nullptr); }, "completion clean");
}

FED_TEST(QueueWaitForRoomWaitsForPop) {
  HttpChunkQueue queue(4, 0, 0);
  PushString(queue, "abcd");
  std::atomic<int> checks{0};
  std::thread consumer([&] { PopString(queue, 4); });
  Check(queue.WaitForRoom([&] { checks++; }), "room appears after the consumer pops");
  consumer.join();
}

FED_TEST(QueueWaitForRoomPropagatesInterrupt) {
  HttpChunkQueue queue(4, 0, 0);
  PushString(queue, "abcd");
  CheckThrows([&] { queue.WaitForRoom([] { throw InterruptException(); }); }, "Interrupted",
              "a throwing check ends the wait for room");
}

FED_TEST(QueuePopPropagatesInterrupt) {
  HttpChunkQueue queue(1024, 0, 0);
  CheckThrows([&] { PopString(queue, 4, [] { throw InterruptException(); }); }, "Interrupted",
              "a throwing check ends a pop with nothing queued");
}

FED_TEST(QueueStallGuardInPop) {
  auto clock = make_shared_ptr<TestClock>();
  clock->on_wait = [&](TestClock::Duration duration) { clock->Advance(duration); };
  HttpChunkQueue queue(1024, 0, 50, clock);
  PushString(queue, "ab");
  CheckThrows([&] { PopString(queue, 4); }, "while waiting for the next batch",
              "a silent producer trips the no-progress guard in pop");
  Check(queue.WasCancelled(), "the stall marks the queue cancelled");
  Check(Contains(queue.Error(), "2 bytes had arrived"), "the stall error counts what arrived: " + queue.Error());
  Check(Contains(queue.Error(), "athena_stream_stall_seconds"), "the stall error names the setting");
}

FED_TEST(QueueStallGuardInCompletion) {
  auto clock = make_shared_ptr<TestClock>();
  clock->on_wait = [&](TestClock::Duration duration) { clock->Advance(duration); };
  HttpChunkQueue queue(1024, 0, 50, clock);
  CheckThrows([&] { queue.WaitForCompletion(nullptr); }, "while waiting for the response to be terminated",
              "an unterminated response trips the guard while waiting for completion");
}

FED_TEST(QueueStallKeepsEarlierError) {
  auto clock = make_shared_ptr<TestClock>();
  clock->on_wait = [&](TestClock::Duration duration) { clock->Advance(duration); };
  HttpChunkQueue queue(1024, 2, 50, clock);
  Check(!queue.Push("abc", 3), "over the ceiling");
  CheckThrows([&] { queue.WaitForCompletion(nullptr); }, "fragment exceeded 2 bytes", "stall keeps the earlier error");
}

FED_TEST(QueueCompletionWaitsForDone) {
  HttpChunkQueue queue(1024, 0, 0);
  std::thread producer([&] {
    PushString(queue, "abc");
    queue.SetDone();
  });
  std::atomic<int> checks{0};
  CheckNoThrow([&] { queue.WaitForCompletion([&] { checks++; }); }, "completion returns once done");
  producer.join();
  Check(queue.TotalBytes() == 3, "producer bytes counted");
}
