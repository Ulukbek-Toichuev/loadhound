/*
LoadHound — Relentless load testing tool for SQL databases.
Copyright © 2025 Toichuev Ulukbek t.ulukbek01@gmail.com

Licensed under the MIT License.
*/

package internal

import "strings"

// DetectQueryType inspects only the outer statement. A SELECT inside a CTE
// does not tell us whether the statement following the CTE returns rows.
func DetectQueryType(query string) string {
	words := outerWords(query)
	with := len(words) > 0 && words[0] == "with"
	for i, word := range words {
		switch word {
		case "select", "show", "describe", "explain", "values", "table":
			return "query"
		case "insert", "update", "delete", "merge":
			for _, next := range words[i+1:] {
				if next == "returning" {
					return "query"
				}
			}
			return "exec"
		case "create", "drop", "alter", "truncate", "call", "do":
			return "exec"
		default:
			if !with {
				return "unknown"
			}
		}
	}
	return "unknown"
}

// Skip comments, quoted literals, identifiers and parenthesized expressions.
// Only the first statement determines dispatch.
func outerWords(s string) []string {
	var words []string
	depth := 0
	for i := 0; i < len(s); {
		c := s[i]
		switch {
		case strings.HasPrefix(s[i:], "--") || (c == '#' && !strings.HasPrefix(s[i:], "#>") && !strings.HasPrefix(s[i:], "#-")):
			for i < len(s) && s[i] != '\n' && s[i] != '\r' {
				i++
			}
		case strings.HasPrefix(s[i:], "/*"):
			i += 2
			for n := 1; i < len(s) && n > 0; {
				switch {
				case strings.HasPrefix(s[i:], "/*"):
					n++
					i += 2
				case strings.HasPrefix(s[i:], "*/"):
					n--
					i += 2
				default:
					i++
				}
			}
		case c == '\'' || c == '"' || c == '`':
			i++
			for i < len(s) {
				ch := s[i]
				i++
				if ch == '\\' && i < len(s) {
					i++
					continue
				}
				if ch == c {
					if i >= len(s) || s[i] != c {
						break
					}
					i++
				}
			}
		case c == '$':
			j := i + 1
			for j < len(s) && wordByte(s[j]) {
				j++
			}
			if j < len(s) && s[j] == '$' {
				delim := s[i : j+1]
				if end := strings.Index(s[j+1:], delim); end >= 0 {
					i = j + 1 + end + len(delim)
					continue
				}
			}
			i++
		case c == '(':
			depth++
			i++
		case c == ')':
			depth--
			i++
		case c == ';' && depth == 0:
			return words
		case depth == 0 && wordByte(c):
			start := i
			for i < len(s) && wordByte(s[i]) {
				i++
			}
			words = append(words, strings.ToLower(s[start:i]))
		default:
			i++
		}
	}
	return words
}

func wordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}
