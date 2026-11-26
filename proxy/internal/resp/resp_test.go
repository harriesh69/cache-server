package resp

import (
	"bufio"
	"bytes"
	"testing"
)

func TestCommandRoundTrip(t *testing.T) {
	in := Command("SET", "key", "hello world\r\nwith newline")
	args, err := ReadCommand(bufio.NewReader(bytes.NewReader(in)))
	if err != nil || len(args) != 3 || args[2] != "hello world\r\nwith newline" {
		t.Fatalf("got %q, %v", args, err)
	}
}

func TestInlineCommand(t *testing.T) {
	args, err := ReadCommand(bufio.NewReader(bytes.NewReader([]byte("PING hello\r\n"))))
	if err != nil || len(args) != 2 || args[0] != "PING" {
		t.Fatalf("got %q, %v", args, err)
	}
}

func TestReadValueKeepsRawBytes(t *testing.T) {
	cases := []string{
		"+OK\r\n", "-ERR bad\r\n", ":42\r\n", "$-1\r\n", "$3\r\nabc\r\n",
		"*2\r\n$1\r\na\r\n:7\r\n", "*0\r\n",
	}
	for _, c := range cases {
		v, err := ReadValue(bufio.NewReader(bytes.NewReader([]byte(c))))
		if err != nil {
			t.Fatalf("%q: %v", c, err)
		}
		if string(v.Raw) != c {
			t.Errorf("raw mismatch: got %q want %q", v.Raw, c)
		}
	}
}

func TestRejectsBadFrames(t *testing.T) {
	for _, c := range []string{"*1\r\n:5\r\n", "*x\r\n", "*1\r\n$3\r\nabcd\r\n"} {
		if _, err := ReadCommand(bufio.NewReader(bytes.NewReader([]byte(c)))); err == nil {
			t.Errorf("%q: expected error", c)
		}
	}
}
