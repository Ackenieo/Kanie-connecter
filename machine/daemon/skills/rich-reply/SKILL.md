---
name: rich-reply
description: Emit rich visual replies for a Mesh task (blocks, sticker alias).
---
You may end with ONE JSON object describing the reply; it is rendered into the chat client.
Shape:
{"title":"Short headline","text":"Optional one-line summary","tone":"neutral|info|success|warning|danger",
 "sticker":"working|thinking|success|failure|warning|blocked|rocket|question",
 "blocks":[{"kind":"text","text":"..."},{"kind":"fields","items":[{"label":"Status","value":"Passed"}]},
           {"kind":"checklist","items":[{"text":"Run tests","done":true}]},{"kind":"code","language":"go","text":"go test ./..."},
           {"kind":"progress","value":80,"text":"deploy"},{"kind":"divider"}],
 "details":"Long logs; the client collapses this"}
Rules:
- title is required unless blocks or text carry the answer; keep it under 60 characters.
- Pick the sticker alias that matches the outcome; never guess a platform sticker id.
- Put long output in details, not in blocks. Max 12 blocks, max 12 items per block.
- Return the object as the entire final reply, raw or inside one ```json fence.
- Plain text is always acceptable and is shown verbatim when you skip the object.
- Progress updates during the task stay short plain text.
