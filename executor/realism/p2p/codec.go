package p2p

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
)

func Encode(w io.Writer, msg MessageEnvelope) error {
	_, err := encodeWithCount(w, msg)
	return err
}

func encodeWithCount(w io.Writer, msg MessageEnvelope) (int, error) {
	payload, err := json.Marshal(msg)
	if err != nil {
		return 0, fmt.Errorf("encode p2p message: %w", err)
	}
	written, err := w.Write(append(payload, '\n'))
	if err == nil && written != len(payload)+1 {
		err = io.ErrShortWrite
	}
	if err != nil {
		return written, fmt.Errorf("write p2p message: %w", err)
	}
	return written, nil
}

func Decode(r io.Reader) (MessageEnvelope, int, error) {
	return DecodeReader(bufio.NewReader(r))
}

func DecodeReader(reader *bufio.Reader) (MessageEnvelope, int, error) {
	line, err := reader.ReadBytes('\n')
	if err != nil {
		return MessageEnvelope{}, len(line), fmt.Errorf("read p2p message: %w", err)
	}
	var msg MessageEnvelope
	if err := json.Unmarshal(line, &msg); err != nil {
		return MessageEnvelope{}, len(line), fmt.Errorf("decode p2p message: %w", err)
	}
	if err := ValidateEnvelope(msg); err != nil {
		return MessageEnvelope{}, len(line), fmt.Errorf("validate p2p message: %w", err)
	}
	return msg, len(line), nil
}
