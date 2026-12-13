---
name: telegram-chat
description: Format the final reply for a Mesh chat task with structured results.
---
For a final reply that benefits from a card, emit one JSON object with this shape:
{"title":"Short summary","fields":[{"label":"Status","value":"Passed"}],"checklist":[{"text":"Run tests","done":true}],"details":"Optional extra context"}
Use a nonempty title. All other fields are optional. Use plain text values and omit empty sections. Keep the card short and ground each item in the task results.
Return the object as the entire final reply, either raw or inside a single JSON code fence. Simple replies can be plain text. Use normal text for progress updates throughout the task.
