package protocol

import (
	"errors"
	"fmt"
	"strings"
)

// ErrEmptyCommand is returned when a parsed line contains no tokens.
var ErrEmptyCommand = errors.New("empty command")

// Command represents a parsed client command.
type Command struct {
	Name string
	Args []string
}

// ParseCommand parses a single text command line into a Command.
// It supports single/double quoted arguments and backslash escaping.
func ParseCommand(line string) (Command, error) {
	tokens, err := tokenize(line)
	if err != nil {
		return Command{}, err
	}
	if len(tokens) == 0 {
		return Command{}, ErrEmptyCommand
	}
	return Command{
		Name: strings.ToUpper(tokens[0]),
		Args: tokens[1:],
	}, nil
}

func tokenize(input string) ([]string, error) {
	var tokens []string
	var buf strings.Builder
	inToken := false
	var quote byte
	escaped := false

	for i := 0; i < len(input); i++ {
		ch := input[i]

		if escaped {
			buf.WriteByte(ch)
			inToken = true
			escaped = false
			continue
		}

		if ch == '\\' && quote != '\'' {
			escaped = true
			inToken = true
			continue
		}

		if quote != 0 {
			if ch == quote {
				quote = 0
			} else {
				buf.WriteByte(ch)
			}
			continue
		}

		switch ch {
		case '\'', '"':
			quote = ch
			inToken = true
		case ' ', '\t', '\r', '\n':
			if inToken {
				tokens = append(tokens, buf.String())
				buf.Reset()
				inToken = false
			}
		default:
			buf.WriteByte(ch)
			inToken = true
		}
	}

	if escaped {
		return nil, errors.New("unterminated escape sequence")
	}
	if quote != 0 {
		return nil, errors.New("unterminated quoted string")
	}
	if inToken {
		tokens = append(tokens, buf.String())
	}
	return tokens, nil
}

// FormatOK formats a successful single-line response.
func FormatOK(msg string) string {
	if msg == "" {
		return "+OK\n"
	}
	return fmt.Sprintf("+%s\n", sanitizeLine(msg))
}

// FormatError formats an error response.
func FormatError(msg string) string {
	return fmt.Sprintf("-ERR %s\n", sanitizeLine(msg))
}

// FormatNil formats a missing-key response.
func FormatNil() string {
	return "(nil)\n"
}

// FormatInt formats an integer response.
func FormatInt(n int) string {
	return fmt.Sprintf(":%d\n", n)
}

// FormatList formats a list of strings as a single line response.
func FormatList(items []string) string {
	if len(items) == 0 {
		return "(empty)\n"
	}
	return fmt.Sprintf("*%d %s\n", len(items), strings.Join(items, " "))
}

func sanitizeLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}
