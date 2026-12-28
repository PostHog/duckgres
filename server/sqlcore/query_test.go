package sqlcore

import "testing"

func TestStripLeadingCommentsFollowsTheEngineLexer(t *testing.T) {
	tests := []struct{ in, want string }{
		{"SELECT 1", "SELECT 1"},
		{" \t\r\n\fSELECT 1 \n", "SELECT 1"},
		{"-- a\nSELECT 1", "SELECT 1"},
		{"-- a\rSELECT 1", "SELECT 1"},
		{"-- a\r\nSELECT 1", "SELECT 1"},
		{"-- a\rSELECT 1 -- b\nSELECT 2", "SELECT 1 -- b\nSELECT 2"},
		{"/**/SELECT 1", "SELECT 1"},
		{"/* a /* b */ c */ SELECT 1", "SELECT 1"},
		{"/* /* */ SELECT 1 -- */ SELECT 2", "SELECT 2"},
		{"/*/ */SELECT 1", "SELECT 1"},
		{"/* -- */SELECT 1", "SELECT 1"},
		{"-- /*\nSELECT 1", "SELECT 1"},
		{"/* a */-- b\r/* c */SELECT 1", "SELECT 1"},
		{"SELECT 1 /* kept */", "SELECT 1 /* kept */"},
		{"", ""},
		{"-- a", ""},
		{"/* a */", ""},
		{"-", "-"},
		{"/", "/"},
		{"*/ SELECT 1", "*/ SELECT 1"},
		// Unterminated: nothing after the opener can be read as a statement.
		{"/* SELECT 1", "/* SELECT 1"},
		{"-- a\n/* /* */ SELECT 1", "/* /* */ SELECT 1"},
		{"/*/", "/*/"},
		// Unicode spaces the engine turns into spaces, and ones it does not.
		{"\u00a0SELECT 1", "SELECT 1"},
		{"\ufeff-- a\n\u2003\u200b\u202f\u205f\u2060\u3000SELECT 1", "SELECT 1"},
		{"\u0085SELECT 1", "\u0085SELECT 1"},
		{"\u2028SELECT 1", "\u2028SELECT 1"},
		{"\u200cSELECT 1", "\u200cSELECT 1"},
		{"\vSELECT 1", "SELECT 1"},
		{"\xc2", "\xc2"},
		{"\xe2\x80", "\xe2\x80"},
	}
	for _, tt := range tests {
		if got := StripLeadingComments(tt.in); got != tt.want {
			t.Errorf("StripLeadingComments(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestSkipComment(t *testing.T) {
	tests := []struct {
		in            string
		at            int
		end           int
		found, closed bool
	}{
		{"a--b\nc", 1, 4, true, true},
		{"a--b\rc", 1, 4, true, true},
		{"--", 0, 2, true, true},
		{"/*a*/b", 0, 5, true, true},
		{"/*/*a*/*/b", 0, 9, true, true},
		{"/*/*a*/b", 0, 8, true, false},
		{"a-b", 1, 1, false, false},
		{"a/b", 1, 1, false, false},
		{"-", 0, 0, false, false},
		{"", 0, 0, false, false},
	}
	for _, tt := range tests {
		end, found, closed := SkipComment(tt.in, tt.at)
		if end != tt.end || found != tt.found || closed != tt.closed {
			t.Errorf("SkipComment(%q, %d) = %d, %v, %v; want %d, %v, %v",
				tt.in, tt.at, end, found, closed, tt.end, tt.found, tt.closed)
		}
	}
}

// unicodeSpaceLen restates the set in duckdbStripUnicodeSpacesOnce, which is
// checked against the engine; the two must not drift apart.
func TestUnicodeSpaceLenMatchesNormalizeUnicodeSpaces(t *testing.T) {
	for r := rune(0x80); r <= 0xFFFF; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		s := string(r)
		want := 0
		if NormalizeUnicodeSpaces(s+"xx") == " xx" {
			want = len(s)
		}
		if got := unicodeSpaceLen(s + "xx"); got != want {
			t.Errorf("unicodeSpaceLen(U+%04X) = %d, want %d", r, got, want)
		}
	}
}
