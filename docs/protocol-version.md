# Event version diagnostics

The accepted-offer log for `POST /realtime/sd` and `POST /v1/connect` includes `advertised_events`. Both simulator transports send the product token `SkydiveEvents/1` in User-Agent. A single matching token yields `v1`; another all-digit version yields `other`. Missing, unreadable or ambiguous hints yield `unknown`. This whitespace-token heuristic does not parse HTTP comments. It emits no raw header or arbitrary version text.

This is a client claim, not authentication, negotiation or proof of native compatibility. The app build, SDP `v=0`, DataChannel ID and HTTP path do not identify the events version. `/healthz` reports the server profile, not the peer. No request is rejected or upgraded on this hint. Only the existing v1 profile is implemented: WebRTC SDP, HTTP 201 answer, ordered negotiated `skydive-events` channel 0 and `session.created` on open. Confirm native behavior separately before adding another decoder.
