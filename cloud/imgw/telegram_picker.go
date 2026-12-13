package imgw

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (t *telegramIM) sendTaskPicker(ctx context.Context, chat c.IMChat, text string, buttons [][]Button) (c.IMMessageRef, error) {
	payload := struct {
		Thread int64                  `json:"message_thread_id,omitempty"`
		ChatID string                 `json:"chat_id"`
		Text   string                 `json:"text"`
		Markup tgInlineKeyboardMarkup `json:"reply_markup"`
	}{ChatID: roomID(chat.ChatID), Thread: tgTopic(chat.ChatID), Text: text, Markup: tgKeyboard(buttons)}
	var msg tgMessage
	if err := t.call(ctx, "sendMessage", payload, &msg); err != nil {
		return c.IMMessageRef{}, err
	}
	return c.IMMessageRef{Chat: chat, MessageID: strconv.FormatInt(msg.MessageID, 10)}, nil
}

func (t *telegramIM) editTaskPicker(ctx context.Context, ref c.IMMessageRef, text string, buttons [][]Button) error {
	id, err := strconv.ParseInt(ref.MessageID, 10, 64)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "invalid telegram message id")
	}
	payload := struct {
		ChatID    string                 `json:"chat_id"`
		MessageID int64                  `json:"message_id"`
		Text      string                 `json:"text"`
		Markup    tgInlineKeyboardMarkup `json:"reply_markup"`
	}{ChatID: roomID(ref.Chat.ChatID), MessageID: id, Text: text, Markup: tgKeyboard(buttons)}
	err = t.call(ctx, "editMessageText", payload, nil)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "message is not modified") {
		return nil
	}
	return err
}

// tgKeyboard converts platform-neutral buttons into Telegram's inline keyboard
// markup; nil buttons become an empty array, which removes the old keyboard.
func tgKeyboard(buttons [][]Button) tgInlineKeyboardMarkup {
	rows := make([][]tgInlineKeyboardButton, 0, len(buttons))
	for _, row := range buttons {
		cells := make([]tgInlineKeyboardButton, 0, len(row))
		for _, button := range row {
			cells = append(cells, tgInlineKeyboardButton{Text: button.Text, CallbackData: button.Data})
		}
		rows = append(rows, cells)
	}
	return tgInlineKeyboardMarkup{InlineKeyboard: rows}
}

func taskPickerText(page, total int) string {
	if total == 0 {
		return "当前没有可指定的机器。可选择自动分配，将任务加入队列。"
	}
	return fmt.Sprintf("选择执行机器（%d/%d）", page+1, total)
}
