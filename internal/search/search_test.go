package search

import (
	"testing"
)

func TestValidateSearchParams(t *testing.T) {
	testCases := []struct {
		name    string
		query   string
		flags   []string
		valid bool
	}{
		{
			name:    "Simple query and flags",
			query:   "test",
			flags:   []string{"-f", "-v"},
			valid: true,
		},
		{
			name:    "Empty query",
			query:   "",
			flags:   []string{"-f", "-v"},
			valid: false,
		},
		{
			name:    "Valid regex query",
			query:   "^test.*$",
			flags:   []string{},
			valid: true,
		},
		{
			name: "Complex regex query",
			query: `^test(\d+)?[a-z]*$`,
			flags: []string{"-f", "-v"},
			valid: true,
		},
		{
			name:    "Invalid regex query",
			query:   "[",
			flags:   []string{"-f", "-v"},
			valid: false,
		},
		{
			name: "Long form flags",
			query: "test",
			flags: []string{"--ignore-case", "--some-other-flag"},
			valid: true,
		},
		{
			name:    "Flags with arguments",
			query:   "test",
			flags:   []string{"-A 3", "--after-context=3", "--before-context 2", "--some-flag = arg"},
			valid: true,
		},
		{
			name:    "Invalid flag format",
			query:   "test",
			flags:   []string{"f", "--", "--f-"},
			valid: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSearchParams(tc.query, tc.flags)
			if tc.valid {
				if err != nil {
					t.Errorf("Expected valid params, but got error: %v", err)
				}
			} else {
				if err == nil {
					t.Errorf("Expected invalid params, but got no error")
				}
			}
		})
	}
}