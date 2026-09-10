package search

import (
	"Distributed-Log-Querier/internal/pb"
	"slices"
	"testing"
)

func TestValidateSearchParams(t *testing.T) {
	testCases := []struct {
		name  string
		query string
		flags []string
		valid bool
	}{
		{
			name:  "Simple query and flags",
			query: "test",
			flags: []string{"-f", "-v"},
			valid: true,
		},
		{
			name:  "Empty query",
			query: "",
			flags: []string{"-f", "-v"},
			valid: false,
		},
		{
			name:  "Valid regex query",
			query: "^test.*$",
			flags: []string{},
			valid: true,
		},
		{
			name:  "Complex regex query",
			query: `^test(\d+)?[a-z]*$`,
			flags: []string{"-f", "-v"},
			valid: true,
		},
		{
			name:  "Invalid regex query",
			query: "[",
			flags: []string{"-f", "-v"},
			valid: false,
		},
		{
			name:  "Long form flags",
			query: "test",
			flags: []string{"--ignore-case", "--some-other-flag"},
			valid: true,
		},
		{
			name:  "Flags with arguments",
			query: "test",
			flags: []string{"-A 3", "--after-context=3", "--before-context 2", "--some-flag = arg"},
			valid: true,
		},
		{
			name:  "Invalid flag format",
			query: "test",
			flags: []string{"f", "--", "--f-"},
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

func TestLocalSearch(t *testing.T) {
	testCases := []struct {
		name           string
		query          string
		flags          []string
		expectError    bool
		expectedResult pb.SearchResult
	}{
		{
			name:           "All lines that do not include `test`",
			query:          "test",
			flags:          []string{"-v"},
			expectError:    false,
			expectedResult: pb.SearchResult{Filename: "test_logs.txt", LineCount: 1, Logs: []string{"glory's name is glory"}},
		},
		{
			name:           "All lines that include `test`",
			query:          "test",
			flags:          []string{},
			expectError:    false,
			expectedResult: pb.SearchResult{Filename: "test_logs.txt", LineCount: 2, Logs: []string{"test one", "test two"}},
		},
		{
			name:           "All lines containing `hjdsgisdg`",
			query:          "hjdsgisdg",
			flags:          []string{},
			expectError:    false,
			expectedResult: pb.SearchResult{Filename: "test_logs.txt", LineCount: 0, Logs: []string{}},
		},
		{
			name:           "Regex query: all lines containing words",
			query:          "[a-z]+",
			flags:          []string{"-E"},
			expectError:    false,
			expectedResult: pb.SearchResult{Filename: "test_logs.txt", LineCount: 3, Logs: []string{"test one", "glory's name is glory", "test two"}},
		},
		{
			name:           "Some malformed command",
			query:          "[a-z+",
			flags:          []string{"-E"},
			expectError:    true,
			expectedResult: pb.SearchResult{Filename: "test_logs.txt", LineCount: 0, Logs: []string{}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := LocalSearch(tc.query, tc.flags)
			if tc.expectError {
				if err == nil {
					t.Errorf("Expected error, but got none")
				}
			} else {
				if err != nil {
					t.Errorf("Unexpected error: %v", err)
				}
				if result.Filename != tc.expectedResult.Filename || result.LineCount != tc.expectedResult.LineCount || !slices.Equal(result.Logs, tc.expectedResult.Logs) {
					t.Errorf(
						"Expected filename: %v, linecount: %v and logs: %v but got filename: %v, linecount: %v, logs: %v",
						tc.expectedResult.Filename, tc.expectedResult.LineCount, tc.expectedResult.Logs, result.Filename, result.LineCount, result.Logs,
					)
				}
			}
		})
	}
}
