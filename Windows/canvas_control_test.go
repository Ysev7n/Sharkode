package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// Canvas session control hardening tests:
//  - retried send ids are idempotent (no second turn, same receipt)
//  - a reused id for another thread/text is rejected
//  - prompts are bound to the thread and turn they arrived on, so an old
//    approval is never applied to a new conversation or a new turn.

func canvasControlHarness(t *testing.T) (*host, *canvasClient, func(canvasRequest) object) {
	t.Helper()
	// Isolate sharing preferences from the real user config.
	cfg := t.TempDir()
	t.Setenv("APPDATA", cfg)
	t.Setenv("HOME", cfg)
	t.Setenv("XDG_CONFIG_HOME", cfg)
	on := true
	if _, err := panelSwitch("canvas-allowed", &on); err != nil {
		t.Fatal(err)
	}
	h := newHost(nil)
	c := &h.canvas
	c.epoch = h.instance
	c.catalog = map[string]object{}
	c.receipts = map[string]string{}
	c.drafts = map[string]*canvasDraft{}
	// Stub the app-server RPC surface so no real Codex CLI is required.
	c.call = func(method string, p object) (object, error) {
		return object{}, nil
	}
	run := func(q canvasRequest) object {
		q.Session = h.instance
		if q.ID == "" {
			q.ID = uuid()
		}
		raw, _ := json.Marshal(object{"_0": q})
		return h.canvasRPC(context.Background(), raw, func(string, string) error { return nil })
	}
	t.Cleanup(func() {
		if c.timer != nil {
			c.timer.Stop()
		}
	})
	return h, c, run
}

func TestCanvasSendRetrySameIDIsIdempotent(t *testing.T) {
	_, c, run := canvasControlHarness(t)
	thread := uuid()
	c.catalog[thread] = object{"id": thread, "phase": "idle"}
	starts := 0
	c.call = func(method string, p object) (object, error) {
		switch method {
		case "turn/start":
			starts++
			if cs(p["clientUserMessageId"]) == "" {
				t.Fatal("turn/start missing clientUserMessageId")
			}
			return object{"turn": object{"id": "turn-1"}}, nil
		case "thread/read":
			return object{"thread": object{"id": thread, "status": object{"type": "active"}, "turns": []any{}}}, nil
		default:
			t.Fatalf("unexpected method %s", method)
			return nil, nil
		}
	}
	if msg := c.create(canvasRequest{Workspace: "", Provider: "Codex"}, object{}); msg == "" {
		// create() needs a registered workspace; fall back to placing a draft directly.
	}
	c.drafts[thread] = &canvasDraft{}
	c.catalog[thread]["owned"] = true

	id := uuid()
	q := canvasRequest{Op: "send", Thread: thread, ID: id, Text: "hello"}
	res := run(q)
	if res["rejected"] != nil {
		t.Fatalf("send rejected: %v", res)
	}
	page := res["state"].(object)["_0"].(object)["agentPage"].(object)
	if cs(page["receipt"]) != "accepted" || starts != 1 {
		t.Fatalf("first send: receipt=%v starts=%d", page["receipt"], starts)
	}
	// Retry with the same id/text (e.g. network drop before the phone got the reply).
	res = run(q)
	if res["rejected"] != nil {
		t.Fatalf("retry rejected: %v", res)
	}
	page = res["state"].(object)["_0"].(object)["agentPage"].(object)
	if cs(page["receipt"]) != "accepted" || starts != 1 {
		t.Fatalf("retry sent twice: receipt=%v starts=%d", page["receipt"], starts)
	}
	// receipt op also reports the stored state without doing work.
	res = run(canvasRequest{Op: "receipt", Thread: thread, ID: id})
	page = res["state"].(object)["_0"].(object)["agentPage"].(object)
	if cs(page["receipt"]) != "accepted" || starts != 1 {
		t.Fatalf("receipt op: %v starts=%d", page["receipt"], starts)
	}
	// The same id must not be reused for a different message or conversation.
	other := uuid()
	c.catalog[other] = object{"id": other, "owned": true, "phase": "idle"}
	c.drafts[other] = &canvasDraft{}
	res = run(canvasRequest{Op: "send", Thread: thread, ID: id, Text: "different text"})
	if res["rejected"] == nil || starts != 1 {
		t.Fatalf("reused id with different text was accepted: %v", res)
	}
	res = run(canvasRequest{Op: "send", Thread: other, ID: id, Text: "hello"})
	if res["rejected"] == nil || starts != 1 {
		t.Fatalf("reused id on another thread was accepted: %v", res)
	}
}

func TestCanvasQueueRetrySurvivesEpochChange(t *testing.T) {
	h, c, run := canvasControlHarness(t)
	_ = h
	thread := uuid()
	c.catalog[thread] = object{"id": thread}
	queued := 0
	c.call = func(method string, p object) (object, error) {
		if method != "thread/queue/add" {
			t.Fatalf("unexpected method %s", method)
		}
		queued++
		return object{"queuedSubmission": object{"id": "q1", "clientUserMessageId": p["clientUserMessageId"]}}, nil
	}
	id := uuid()
	q := canvasRequest{Op: "send", Thread: thread, ID: id, Text: "queue me"}
	if res := run(q); res["rejected"] != nil || queued != 1 {
		t.Fatalf("send failed: %v queued=%d", res, queued)
	}
	// Sharing is re-enabled: a new epoch resets the catalog but must not erase
	// the receipt for this send id, otherwise a reconnecting phone would resend.
	h.Lock()
	h.instance = uuid()
	h.Unlock()
	c.ensureEpoch(h.instance)
	if len(c.catalog) != 0 {
		t.Fatal("catalog not reset on epoch change")
	}
	// A retried send with the same id returns the stored receipt and does not
	// reach Codex again, even though the catalog is empty until the phone refreshes.
	res := run(q)
	if res["rejected"] != nil {
		t.Fatalf("retry after epoch change rejected: %v", res)
	}
	page := res["state"].(object)["_0"].(object)["agentPage"].(object)
	if cs(page["receipt"]) != "accepted" || queued != 1 {
		t.Fatalf("retry after epoch change sent again: receipt=%v queued=%d", page["receipt"], queued)
	}
}

func TestCanvasStaleApprovalNotAppliedToOtherThreadOrTurn(t *testing.T) {
	_, c, run := canvasControlHarness(t)
	threadA, threadB := uuid(), uuid()
	for _, id := range []string{threadA, threadB} {
		c.catalog[id] = object{"id": id, "owned": true, "phase": "running"}
		c.drafts[id] = &canvasDraft{turn: "turn-A"}
	}
	c.drafts[threadB].turn = "turn-B"
	replies := 0
	c.respond = func(value any) error {
		replies++
		return nil
	}
	// Approval request arrives on thread A / turn-A.
	c.event(object{"id": 11, "method": "item/commandExecution/requestApproval", "params": object{"threadId": threadA, "turnId": "turn-A", "command": "echo hi"}})
	dA := c.drafts[threadA]
	if len(dA.questions) != 1 {
		t.Fatal("prompt not recorded")
	}
	promptID := cs(dA.questions[0].card["id"])

	// The phone answers, but the request is scoped to thread B (e.g. stale UI
	// after switching conversations): it must not reach thread A's prompt.
	res := run(canvasRequest{Op: "answer", Thread: threadB, Prompt: promptID, Text: "accept"})
	if res["rejected"] == nil || replies != 0 {
		t.Fatalf("cross-thread approval accepted: %v replies=%d", res, replies)
	}
	// Answering with the correct thread but after the draft moved to a new turn
	// must also fail: the prompt belonged to turn-A.
	c.drafts[threadA].turn = "turn-A2"
	res = run(canvasRequest{Op: "answer", Thread: threadA, Prompt: promptID, Text: "accept"})
	if res["rejected"] == nil || replies != 0 {
		t.Fatalf("stale-turn approval accepted: %v replies=%d", res, replies)
	}
	// Restore the turn and confirm the prompt is still answerable exactly once.
	c.drafts[threadA].turn = "turn-A"
	res = run(canvasRequest{Op: "answer", Thread: threadA, Prompt: promptID, Text: "accept"})
	if res["rejected"] != nil || replies != 1 {
		t.Fatalf("valid approval failed: %v replies=%d", res, replies)
	}
	res = run(canvasRequest{Op: "answer", Thread: threadA, Prompt: promptID, Text: "accept"})
	if res["rejected"] == nil || replies != 1 {
		t.Fatalf("approval replayed: %v replies=%d", res, replies)
	}
}

func TestCanvasResolvedRequestDropsStalePrompt(t *testing.T) {
	_, c, run := canvasControlHarness(t)
	thread := uuid()
	c.catalog[thread] = object{"id": thread, "owned": true, "phase": "running"}
	c.drafts[thread] = &canvasDraft{turn: "turn-1"}
	replies := 0
	c.respond = func(value any) error {
		replies++
		return nil
	}
	c.event(object{"id": 21, "method": "item/fileChange/requestApproval", "params": object{"threadId": thread, "turnId": "turn-1", "reason": "edit"}})
	d := c.drafts[thread]
	if len(d.questions) != 1 {
		t.Fatal("prompt not recorded")
	}
	promptID := cs(d.questions[0].card["id"])
	// The desktop answered this request already; the phone still shows the card.
	c.event(object{"method": "serverRequest/resolved", "params": object{"threadId": thread, "requestId": 21}})
	if len(d.questions) != 0 {
		t.Fatalf("resolved prompt kept: %d", len(d.questions))
	}
	res := run(canvasRequest{Op: "answer", Thread: thread, Prompt: promptID, Text: "accept"})
	if res["rejected"] == nil || replies != 0 {
		t.Fatalf("resolved prompt answered: %v replies=%d", res, replies)
	}
	// A second, unrelated request keeps working afterwards.
	c.event(object{"id": 22, "method": "item/fileChange/requestApproval", "params": object{"threadId": thread, "turnId": "turn-1", "reason": "edit2"}})
	if len(d.questions) != 1 {
		t.Fatal("new prompt not recorded")
	}
	if res := run(canvasRequest{Op: "answer", Thread: thread, Prompt: cs(d.questions[0].card["id"]), Text: "decline"}); res["rejected"] != nil || replies != 1 {
		t.Fatalf("follow-up prompt failed: %v replies=%d", res, replies)
	}
}

func TestCanvasApprovalInputScopedToThread(t *testing.T) {
	_, c, run := canvasControlHarness(t)
	threadA, threadB := uuid(), uuid()
	for _, id := range []string{threadA, threadB} {
		c.catalog[id] = object{"id": id, "owned": true, "phase": "running"}
		c.drafts[id] = &canvasDraft{turn: "t"}
	}
	replies := 0
	c.respond = func(value any) error {
		replies++
		if !strings.Contains(cs(anyToString(value)), "my answer") {
			t.Fatalf("unexpected reply payload: %v", value)
		}
		return nil
	}
	c.event(object{"id": 31, "method": "item/tool/requestUserInput", "params": object{
		"threadId": threadA, "turnId": "t",
		"questions": []any{object{"id": "q1", "header": "Q", "question": "why?", "options": []any{object{"label": "A", "description": ""}}}},
	}})
	dA := c.drafts[threadA]
	if len(dA.questions) != 1 {
		t.Fatal("input prompt not recorded")
	}
	promptID := cs(dA.questions[0].card["id"])
	q := canvasRequest{Op: "answer", Thread: threadB, Prompt: promptID, Answers: map[string]string{"q1": "my answer"}}
	if res := run(q); res["rejected"] == nil || replies != 0 {
		t.Fatalf("cross-thread input accepted: %v", res)
	}
	q.Thread = threadA
	if res := run(q); res["rejected"] != nil || replies != 1 {
		t.Fatalf("valid input rejected: %v replies=%d", res, replies)
	}
}

func anyToString(v any) string {
	if b, err := json.Marshal(v); err == nil {
		return string(b)
	}
	return ""
}
