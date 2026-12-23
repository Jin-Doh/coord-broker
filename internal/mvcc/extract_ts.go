package mvcc

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
)

// ExtractTSSymbols scans TypeScript/JavaScript source with a pure-Go lexical outline scanner
// and extracts top-level/exported declarations (interface, type, class, function, const, enum).
// On any syntax anomaly (unbalanced delimiters, unterminated string/comment/template), it falls
// back conservatively to a single file-level lock symbol with Fallback=true.
func ExtractTSSymbols(relPath string, src []byte) ([]SymbolInfo, error) {
	rel := NormalizeRelPath(relPath)
	text := string(src)
	fallback := func(reason string) ([]SymbolInfo, error) {
		err := fmt.Errorf("ts outline scan %s: %s", rel, reason)
		return []SymbolInfo{{
			ID:       FormatFileFallbackSymbol("ts", rel),
			Kind:     SymbolFile,
			Name:     rel,
			SigHash:  crypto.SHA256Hex(src),
			Fallback: true,
			Detail:   reason,
		}}, err
	}

	type delim struct {
		ch   byte
		line int
	}

	var (
		stack      []delim
		out        []SymbolInfo
		line       = 1
		i          = 0
		n          = len(text)
		lineBuf    strings.Builder
		stmtStart  = true
		templateDepthStack []int
	)

	handleTopLevelLine := func(rawLine string, ln int) {
		s := strings.TrimSpace(rawLine)
		if s == "" {
			return
		}
		exported := false
		if strings.HasPrefix(s, "export ") {
			exported = true
			s = strings.TrimSpace(strings.TrimPrefix(s, "export "))
		}
		if strings.HasPrefix(s, "default ") {
			s = strings.TrimSpace(strings.TrimPrefix(s, "default "))
		}
		if strings.HasPrefix(s, "declare ") {
			s = strings.TrimSpace(strings.TrimPrefix(s, "declare "))
		}
		if strings.HasPrefix(s, "async ") {
			s = strings.TrimSpace(strings.TrimPrefix(s, "async "))
		}
		if strings.HasPrefix(s, "abstract ") {
			s = strings.TrimSpace(strings.TrimPrefix(s, "abstract "))
		}

		var kindStr, name string
		for _, kw := range []string{"interface", "type", "class", "function", "const", "enum"} {
			if strings.HasPrefix(s, kw) {
				rest := s[len(kw):]
				if len(rest) == 0 {
					continue
				}
				// Allow "function*" generator syntax.
				if kw == "function" && strings.HasPrefix(rest, "*") {
					rest = rest[1:]
				}
				if !unicode.IsSpace(rune(rest[0])) {
					continue
				}
				rest = strings.TrimSpace(rest)
				end := 0
				for end < len(rest) && isIdentChar(rest[end], end == 0) {
					end++
				}
				if end > 0 {
					kindStr = kw
					name = rest[:end]
				}
				break
			}
		}
		if kindStr == "" || name == "" {
			return
		}

		symKind := SymbolKind(kindStr)
		out = append(out, SymbolInfo{
			ID:       fmt.Sprintf("ts:%s::%s:%s", rel, kindStr, name),
			Kind:     symKind,
			Name:     name,
			Exported: exported,
			SigHash:  crypto.SHA256Hex([]byte(kindStr + " " + name + " " + strings.TrimSpace(rawLine))),
			Line:     ln,
		})
	}

	stmtLine := 1

	for i < n {
		c := text[i]

		// Line comment
		if c == '/' && i+1 < n && text[i+1] == '/' {
			i += 2
			for i < n && text[i] != '\n' {
				i++
			}
			continue
		}

		// Block comment
		if c == '/' && i+1 < n && text[i+1] == '*' {
			startLine := line
			i += 2
			closed := false
			for i+1 < n {
				if text[i] == '\n' {
					line++
				}
				if text[i] == '*' && text[i+1] == '/' {
					i += 2
					closed = true
					break
				}
				i++
			}
			if !closed {
				return fallback(fmt.Sprintf("unterminated block comment starting at line %d", startLine))
			}
			continue
		}

		// Single or double quoted string
		if c == '\'' || c == '"' {
			quote := c
			startLine := line
			i++
			closed := false
			for i < n {
				ch := text[i]
				if ch == '\\' {
					i += 2
					continue
				}
				if ch == '\n' {
					return fallback(fmt.Sprintf("unterminated string literal at line %d", startLine))
				}
				if ch == quote {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return fallback(fmt.Sprintf("unterminated string literal at line %d", startLine))
			}
			if len(stack) == 0 {
				lineBuf.WriteByte(' ')
			}
			continue
		}

		// Template literal
		if c == '`' {
			startLine := line
			i++
			closed, enterExpr, newLine := scanTemplateBody(text, &i, line)
			line = newLine
			if enterExpr {
				templateDepthStack = append(templateDepthStack, len(stack))
				stack = append(stack, delim{ch: '{', line: startLine})
				continue
			}
			if !closed {
				return fallback(fmt.Sprintf("unterminated template literal at line %d", startLine))
			}
			if len(stack) == 0 {
				lineBuf.WriteByte(' ')
			}
			continue
		}

		if c == '\n' {
			if len(stack) == 0 && lineBuf.Len() > 0 {
				handleTopLevelLine(lineBuf.String(), stmtLine)
				lineBuf.Reset()
				stmtStart = true
			}
			line++
			i++
			continue
		}

		// Capture top-level declaration text before delimiters descend.
		if len(stack) == 0 {
			if stmtStart && !unicode.IsSpace(rune(c)) {
				stmtLine = line
				stmtStart = false
			}
			if c == '{' || c == ';' {
				if lineBuf.Len() > 0 {
					handleTopLevelLine(lineBuf.String(), stmtLine)
					lineBuf.Reset()
					stmtStart = true
				}
			} else {
				lineBuf.WriteByte(c)
			}
		}

		switch c {
		case '{', '(', '[':
			stack = append(stack, delim{ch: c, line: line})
		case '}', ')', ']':
			if len(stack) == 0 {
				return fallback(fmt.Sprintf("unexpected closing %q at line %d", c, line))
			}
			top := stack[len(stack)-1]
			if !matchingDelim(top.ch, c) {
				return fallback(fmt.Sprintf("mismatched delimiter %q (opened %q at line %d) at line %d", c, top.ch, top.line, line))
			}
			stack = stack[:len(stack)-1]
			// Resume scanning template literal if this '}' closed a `${...}` interpolation.
			if c == '}' && len(templateDepthStack) > 0 && len(stack) == templateDepthStack[len(templateDepthStack)-1] {
				templateDepthStack = templateDepthStack[:len(templateDepthStack)-1]
				i++
				closed, enterExpr, newLine := scanTemplateBody(text, &i, line)
				line = newLine
				if enterExpr {
					templateDepthStack = append(templateDepthStack, len(stack))
					stack = append(stack, delim{ch: '{', line: line})
					continue
				}
				if !closed {
					return fallback(fmt.Sprintf("unterminated template literal at line %d", line))
				}
				continue
			}
		}
		i++
	}

	if len(stack) > 0 {
		top := stack[len(stack)-1]
		return fallback(fmt.Sprintf("unclosed %q opened at line %d", top.ch, top.line))
	}
	if len(templateDepthStack) > 0 {
		return fallback("unclosed template interpolation")
	}
	if lineBuf.Len() > 0 {
		handleTopLevelLine(lineBuf.String(), stmtLine)
	}

	// Deduplicate identical IDs while preserving first occurrence order.
	seen := make(map[string]struct{}, len(out))
	dedup := make([]SymbolInfo, 0, len(out))
	for _, sym := range out {
		if _, dup := seen[sym.ID]; dup {
			continue
		}
		seen[sym.ID] = struct{}{}
		dedup = append(dedup, sym)
	}
	return dedup, nil
}

func scanTemplateBody(text string, idx *int, line int) (closed bool, enterExpr bool, newLine int) {
	i := *idx
	n := len(text)
	for i < n {
		ch := text[i]
		if ch == '\\' {
			i += 2
			continue
		}
		if ch == '\n' {
			line++
			i++
			continue
		}
		if ch == '$' && i+1 < n && text[i+1] == '{' {
			*idx = i + 2
			return false, true, line
		}
		if ch == '`' {
			*idx = i + 1
			return true, false, line
		}
		i++
	}
	*idx = i
	return false, false, line
}

func matchingDelim(open, close byte) bool {
	return (open == '{' && close == '}') ||
		(open == '(' && close == ')') ||
		(open == '[' && close == ']')
}

func isIdentChar(b byte, first bool) bool {
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b == '$' {
		return true
	}
	return !first && b >= '0' && b <= '9'
}
