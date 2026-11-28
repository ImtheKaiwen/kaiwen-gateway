# ADR-0010: Mid-session conversation guidance

- **Status:** Proposed (implemented on `feat/conversation-guidance`; maintainer acceptance pending)
- **Date:** 2026-11-28
- **Extends:** [ADR-0008](0008-realtime-semantic-tool-side-channel.md)
- **Sources:** developers.openai.com Realtime client/server event reference and the
  live-conversations guide, read 2026-11-28

## Context

An application may learn something during a call that should change how the model speaks.
Both providers accept this while a session runs, in different ways. The semantic port had no
public method for it, and applications must not write raw provider events.

## Decision

Add an optional `ConversationGuidancePort`: `guidance_mode` and
`set_guidance(guidance | None, reset_note=...)`.

- Realtime (`replace`): `session.update` with `session.type = "realtime"` and
  `instructions` = base instructions plus guidance. `None` restores the base instructions;
  an empty string clears them, as documented.
- GPT-Live (`append`): `session.instructions.append` with `delegation_id: null`. Earlier text
  cannot be removed, so withdrawing guidance requires an application-supplied `reset_note`.
- Text is limited to 1000 characters (GPT-Live documents a 500-token limit).
- A rejection that names a guidance command is a non-fatal `ProviderErrorEvent`
  (`guidance_rejected`); every other error behaves as before.
- Gateway does not decide when or what to send, and adds no emotion or policy logic.

## Consequences

- GPT-Live documents that appended instructions can interrupt speech in progress; timing is
  the caller's responsibility.
- No delivery confirmation is awaited or surfaced.
- Verification is mock-only. Whether either live model changes how it speaks, and the exact
  live rejection shapes, are **NOT_VERIFIED**.
