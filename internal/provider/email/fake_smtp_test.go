package email

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeSMTP struct {
	listener net.Listener
	rcptCode int
	dataCode int

	mu     sync.Mutex
	conn   net.Conn
	closed bool
	err    error
	data   string
	from   string
	rcpts  []string

	done chan struct{}
}

func startFakeSMTP(t *testing.T, rcptCode, dataCode int) *fakeSMTP {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake SMTP: %v", err)
	}
	server := &fakeSMTP{
		listener: listener,
		rcptCode: rcptCode,
		dataCode: dataCode,
		done:     make(chan struct{}),
	}
	go server.serve()

	t.Cleanup(func() {
		server.close()
		server.wait(t)
	})
	return server
}

func (s *fakeSMTP) addr() string {
	return s.listener.Addr().String()
}

func (s *fakeSMTP) serve() {
	defer close(s.done)

	conn, err := s.listener.Accept()
	if err != nil {
		if !errors.Is(err, net.ErrClosed) {
			s.setErr(err)
		}
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	s.conn = conn
	s.mu.Unlock()

	defer func() {
		_ = conn.Close()
	}()

	if err := s.handle(conn); err != nil {
		s.setErr(err)
	}
}

func (s *fakeSMTP) handle(conn net.Conn) error {
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	if err := writeSMTPResponse(writer, "220 fake ESMTP"); err != nil {
		return err
	}

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		command := strings.TrimRight(line, "\r\n")
		upper := strings.ToUpper(command)
		switch {
		case strings.HasPrefix(upper, "EHLO "):
			if err := writeSMTPResponse(writer, "250-fake\r\n250 HELP"); err != nil {
				return err
			}
		case strings.HasPrefix(upper, "HELO "):
			if err := writeSMTPResponse(writer, "250 fake"); err != nil {
				return err
			}
		case upper == "NOOP", upper == "RSET":
			if err := writeSMTPResponse(writer, "250 OK"); err != nil {
				return err
			}
		case strings.HasPrefix(upper, "MAIL FROM:"):
			s.mu.Lock()
			s.from = strings.TrimSpace(command[len("MAIL FROM:"):])
			s.mu.Unlock()
			if err := writeSMTPResponse(writer, "250 OK"); err != nil {
				return err
			}
		case strings.HasPrefix(upper, "RCPT TO:"):
			s.mu.Lock()
			s.rcpts = append(s.rcpts, strings.TrimSpace(command[len("RCPT TO:"):]))
			s.mu.Unlock()
			response := "250 OK"
			if s.rcptCode != 0 {
				response = fmt.Sprintf("%d recipient rejected", s.rcptCode)
			}
			if err := writeSMTPResponse(writer, response); err != nil {
				return err
			}
		case upper == "DATA":
			if s.dataCode != 0 {
				response := fmt.Sprintf("%d data rejected", s.dataCode)
				if err := writeSMTPResponse(writer, response); err != nil {
					return err
				}
				continue
			}
			if err := writeSMTPResponse(writer, "354 end data with <CR><LF>.<CR><LF>"); err != nil {
				return err
			}
			data, err := readSMTPData(reader)
			if err != nil {
				return err
			}
			s.mu.Lock()
			s.data = data
			s.mu.Unlock()
			if err := writeSMTPResponse(writer, "250 OK: queued"); err != nil {
				return err
			}
		case upper == "QUIT":
			_ = writeSMTPResponse(writer, "221 bye")
			return nil
		default:
			if err := writeSMTPResponse(writer, "502 command not implemented"); err != nil {
				return err
			}
		}
	}
}

func readSMTPData(reader *bufio.Reader) (string, error) {
	var data strings.Builder
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return "", err
		}
		if line == ".\r\n" || line == ".\n" {
			return data.String(), nil
		}
		if strings.HasPrefix(line, "..") {
			line = line[1:]
		}
		data.WriteString(line)
	}
}

func writeSMTPResponse(writer *bufio.Writer, response string) error {
	if _, err := writer.WriteString(response + "\r\n"); err != nil {
		return err
	}
	return writer.Flush()
}

func (s *fakeSMTP) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	conn := s.conn
	s.mu.Unlock()

	_ = s.listener.Close()
	if conn != nil {
		_ = conn.Close()
	}
}

func (s *fakeSMTP) wait(t *testing.T) {
	t.Helper()

	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("fake SMTP server did not stop")
	}
	if err := s.serveErr(); err != nil {
		t.Fatalf("fake SMTP server: %v", err)
	}
}

func (s *fakeSMTP) capturedData() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data
}

func (s *fakeSMTP) capturedFrom() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.from
}

func (s *fakeSMTP) capturedRecipients() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.rcpts...)
}

func (s *fakeSMTP) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *fakeSMTP) serveErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}
