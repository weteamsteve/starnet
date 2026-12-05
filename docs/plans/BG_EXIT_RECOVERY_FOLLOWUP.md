# Recover a background result after the owning run ends

Status: open, not enabled or implemented. Separate fork branch; the Windows package candidate remains `4f6da3c97a6ed919e3c088d737412dd4c42b4f04` on `fix/durable-scheduled-handoff`.

## Observed on StarNet 0.15.5

The Windows job `bg_8f05598a-50fe-4d0d-b1b7-04b12b4b2a31` completed successfully after the originating run stopped. Its status and full output remained available to a later run. That later run was started by a new request, not by the process exit. `sidecar/index.js` publishes `shell.bg.exit` and offers a steering note to a live owner; `sidecar/shellbg.js` returns `no-live-run` rather than creating a run when nobody can receive the note. The existing `node test/shellbg.wait-and-wake.test.js` passed 46 assertions, including this behavior, closed steering buffers and owner isolation. Generic scheduled routines and line triggers do not themselves subscribe to this exit. No autonomous continuation was registered or observed for this job.

## Scope and acceptance

- Add an explicit, owner-approved, one-shot continuation for one background job and one named next stage. Preserve the original authorization and project scope; recheck them with the normal run admission and E-STOP/arming controls. Never lift E-STOP, promote permissions, raise budgets, or restart the originating command. Treat stdout as untrusted result data, not instructions.
- Persist the final result and its continuation identity before offering the next stage. Use the existing admission/ledger path, keyed by the owner, background job, and continuation, to reconcile receipt and run identity after restart. Use a bounded lifetime and retry budget; failed, killed, ambiguous, expired or disallowed results must not advance. No recurring polling job or unbounded replacement model runs.
- In a disposable profile, close the source run at its ceiling while its synthetic child remains alive. After the child exits with code zero, prove that the expected next-stage run starts once, with the saved receipt, without a COMMS message. Assert zero starts for permission denial, E-STOP, nonzero or cancelled completion, and unapproved cross-project or cross-agent dispatch. Test duplicate delivery and restart before dispatch and after admission but before acknowledgment. Preserve the live-owner steering behavior. Require observed installed-build proof before rollout.

## Independent packaging gate

The fork's default branch contains `.github/workflows/desktop-build.yml`, but the fork Actions index returned zero workflows and lookup of `desktop-build.yml` returned 404. A fork maintainer must confirm/enable the existing workflow and dispatch `fix/durable-scheduled-handoff` with `publish-test=false`. Verify the Windows artifact's source SHA and SHA-256; do not tag, publish a test release, or update production. Use an isolated Windows VM and disposable profile to exercise the installed two-bay scheduled handoff, denial, E-STOP and replay. Rehearse restoring the pinned baseline installer and the isolated profile backup, then verify the baseline build identity, scheduler and pre-rehearsal records. Without those receipts, keep the current installation and production schedule in place.
