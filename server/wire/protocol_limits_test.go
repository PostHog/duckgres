package wire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func frame(msgType byte, body []byte) []byte {
	out := []byte{msgType, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(out[1:], uint32(len(body)+4))
	return append(out, body...)
}

func rawHeader(msgType byte, length int32) []byte {
	out := []byte{msgType, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(out[1:], uint32(length))
	return out
}

func TestReadMessageHeaderValidatesLengthBeforeBody(t *testing.T) {
	hdr, err := ReadMessageHeader(bytes.NewReader(frame(MsgQuery, []byte("SELECT 1\x00"))))
	if err != nil {
		t.Fatalf("ReadMessageHeader: %v", err)
	}
	if hdr.Type != MsgQuery || hdr.BodyLen != 9 || hdr.Length() != 13 {
		t.Fatalf("header = %+v (length %d), want Q/9/13", hdr, hdr.Length())
	}

	for _, length := range []int32{-1, 0, 3, MaxMessageLength + 1} {
		_, err := ReadMessageHeader(bytes.NewReader(rawHeader(MsgQuery, length)))
		var fe *FrameError
		if !errors.As(err, &fe) {
			t.Fatalf("length %d: error = %v, want *FrameError", length, err)
		}
	}

	if _, err := ReadMessageHeader(bytes.NewReader(nil)); err != io.EOF {
		t.Fatalf("empty stream: error = %v, want io.EOF", err)
	}
	if _, err := ReadMessageHeader(bytes.NewReader([]byte{MsgSync, 0})); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("partial header: error = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestClassifyFrontendMessage(t *testing.T) {
	cases := map[byte]FrontendMessageClass{
		MsgClose: FrontendMessageSmall, MsgDescribe: FrontendMessageSmall, MsgExecute: FrontendMessageSmall,
		MsgFlush: FrontendMessageSmall, MsgSync: FrontendMessageSmall, MsgTerminate: FrontendMessageSmall,
		MsgCopyDone: FrontendMessageSmall, MsgCopyFail: FrontendMessageSmall,
		MsgQuery: FrontendMessageStatement, MsgParse: FrontendMessageStatement, MsgBind: FrontendMessageStatement,
		MsgCopyData: FrontendMessageCopyData,
		MsgPassword: FrontendMessageInvalid, 'F': FrontendMessageInvalid, 0: FrontendMessageInvalid,
	}
	for msgType, want := range cases {
		if got := ClassifyFrontendMessage(msgType); got != want {
			t.Errorf("ClassifyFrontendMessage(%q) = %v, want %v", msgType, got, want)
		}
	}
}

func TestDiscardMessageBodyDoesNotAllocate(t *testing.T) {
	const bodyLen = 4 << 20
	src := bytes.NewReader(make([]byte, bodyLen))
	br := bufio.NewReaderSize(src, 64<<10)
	allocs := testing.AllocsPerRun(5, func() {
		_, _ = src.Seek(0, io.SeekStart)
		br.Reset(src)
		if err := DiscardMessageBody(br, bodyLen); err != nil {
			t.Fatalf("DiscardMessageBody: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("DiscardMessageBody allocated %v times per %d-byte body, want 0", allocs, bodyLen)
	}

	// A short stream is an error, not a silent partial discard.
	if err := DiscardMessageBody(bufio.NewReader(bytes.NewReader(make([]byte, 10))), 20); err == nil {
		t.Fatal("DiscardMessageBody on a short stream returned nil")
	}
}

func TestReadPasswordMessageChecksTypeBeforeBody(t *testing.T) {
	body, err := ReadPasswordMessage(bytes.NewReader(frame(MsgPassword, []byte("secret\x00"))))
	if err != nil || string(body) != "secret\x00" {
		t.Fatalf("ReadPasswordMessage = %q, %v", body, err)
	}

	// Another type is refused without reading its body.
	stream := bytes.NewReader(append(rawHeader(MsgQuery, 1<<30), 'x'))
	_, err = ReadPasswordMessage(stream)
	var unexpected *UnexpectedMessageError
	if !errors.As(err, &unexpected) || unexpected.Type != MsgQuery {
		t.Fatalf("wrong type: error = %v, want *UnexpectedMessageError(Q)", err)
	}
	if stream.Len() != 1 {
		t.Fatalf("body bytes consumed for a refused type: %d left, want 1", stream.Len())
	}

	// Oversized password messages are refused before allocation.
	_, err = ReadPasswordMessage(bytes.NewReader(rawHeader(MsgPassword, MaxPasswordMessageLength+1)))
	var fe *FrameError
	if !errors.As(err, &fe) || fe.Limit != MaxPasswordMessageLength {
		t.Fatalf("oversized password: error = %v, want *FrameError with the password limit", err)
	}

	// Exactly at the limit is accepted.
	atLimit := make([]byte, MaxPasswordMessageLength-4)
	if _, err := ReadPasswordMessage(bytes.NewReader(frame(MsgPassword, atLimit))); err != nil {
		t.Fatalf("password at the limit: %v", err)
	}
}
