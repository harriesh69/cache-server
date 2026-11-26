// Package resp reads and writes the Redis Serialization Protocol.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const maxBulk = 16 << 20 // matches the server's 16 MiB limit

var ErrProtocol = errors.New("resp: protocol error")

// Value is one RESP reply. Raw holds the exact bytes received, so the proxy
// can forward backend replies without re-encoding them.
type Value struct {
	Type  byte // '+', '-', ':', '$', '*'
	Str   string
	Int   int64
	Null  bool
	Array []Value
	Raw   []byte
}

// ReadCommand reads one client command: a RESP array of bulk strings, or an
// inline command such as "PING\r\n" typed into telnet.
func ReadCommand(r *bufio.Reader) ([]string, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 || n > 1024*1024 {
		return nil, ErrProtocol
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		head, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(head) == 0 || head[0] != '$' {
			return nil, ErrProtocol
		}
		s, _, err := readBulkBody(r, head)
		if err != nil {
			return nil, err
		}
		args = append(args, s)
	}
	return args, nil
}

// ReadValue reads one complete reply of any type, keeping its raw bytes.
func ReadValue(r *bufio.Reader) (Value, error) {
	var raw []byte
	v, err := readValue(r, &raw)
	v.Raw = raw
	return v, err
}

func readValue(r *bufio.Reader, raw *[]byte) (Value, error) {
	line, err := readLine(r)
	if err != nil {
		return Value{}, err
	}
	*raw = append(*raw, line...)
	*raw = append(*raw, '\r', '\n')
	if len(line) == 0 {
		return Value{}, ErrProtocol
	}
	v := Value{Type: line[0]}
	switch line[0] {
	case '+', '-':
		v.Str = line[1:]
	case ':':
		v.Int, err = strconv.ParseInt(line[1:], 10, 64)
		if err != nil {
			return Value{}, ErrProtocol
		}
	case '$':
		s, null, err := readBulkBody(r, line)
		if err != nil {
			return Value{}, err
		}
		v.Str, v.Null = s, null
		if !null {
			*raw = append(*raw, s...)
			*raw = append(*raw, '\r', '\n')
		}
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil || n > 1024*1024 {
			return Value{}, ErrProtocol
		}
		if n < 0 {
			v.Null = true
			return v, nil
		}
		v.Array = make([]Value, 0, n)
		for i := 0; i < n; i++ {
			item, err := readValue(r, raw)
			if err != nil {
				return Value{}, err
			}
			v.Array = append(v.Array, item)
		}
	default:
		return Value{}, ErrProtocol
	}
	return v, nil
}

func readBulkBody(r *bufio.Reader, head string) (string, bool, error) {
	n, err := strconv.Atoi(head[1:])
	if err != nil || n > maxBulk {
		return "", false, ErrProtocol
	}
	if n < 0 {
		return "", true, nil
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", false, err
	}
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return "", false, ErrProtocol
	}
	return string(buf[:n]), false, nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}

// Encoding helpers.

func Command(args ...string) []byte {
	b := []byte("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	return b
}

func Simple(s string) []byte { return []byte("+" + s + "\r\n") }
func Error(s string) []byte  { return []byte("-" + s + "\r\n") }
func Integer(n int64) []byte { return []byte(":" + strconv.FormatInt(n, 10) + "\r\n") }
func Bulk(s string) []byte   { return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)) }
func BulkArray(items []string) []byte {
	b := []byte("*" + strconv.Itoa(len(items)) + "\r\n")
	for _, s := range items {
		b = append(b, Bulk(s)...)
	}
	return b
}
