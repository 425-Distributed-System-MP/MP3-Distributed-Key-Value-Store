package search

import (
	"MP2-Distributed-Group-Membership/mp1/internal/errors"
	"MP2-Distributed-Group-Membership/mp1/internal/pb"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
)

func ValidateSearchParams(query string, flags []string) error {
	log.Println("Validating search parameters:")
	// check the query is not empty
	if query == "" {
		log.Println("Validation failed: query is empty")
		return &errors.LogQueryError{Code: errors.InvalidQuery, Message: "Query cannot be empty"}
	}
	// check that regex query compiles correctly
	_, err := regexp.Compile(query)
	if err != nil {
		log.Printf("Validation failed: invalid regex query: %v", err)
		return &errors.LogQueryError{Code: errors.InvalidQuery, Message: fmt.Sprintf("Invalid regex query: %v", err)}
	}
	// check that flags are valid:
	// - begin with a dash (optional double dash for long form flags)
	// - contain at least one alphanumeric character after the dash
	// - may contain hyphens in the middle of the flag name, otherwise only alphanumeric characters
	// - contain optional arguments separated by spaces or equals signs (e.g., -A 3)
	for _, flag := range flags {
		if !strings.HasPrefix(flag, "-") {
			log.Printf("Validation failed: invalid flag format: %s", flag)
			return &errors.LogQueryError{Code: errors.InvalidFlags, Message: "Flags must begin with a dash"}
		}
		if !regexp.MustCompile(`^--?[\w]+(-[\w]+)*(?:[\s=]+[^\s]+)?$`).MatchString(flag) {
			log.Printf("Validation failed: invalid flag format: %s", flag)
			return &errors.LogQueryError{Code: errors.InvalidFlags, Message: "Flags must contain only alphanumeric characters after the dash"}
		}
	}
	return nil
}

func LocalSearch(query string, flags []string) (pb.SearchResult, error) {
	filepath := os.Getenv("LOGS_FILE")
	// for testing purposes, fallback to the test_logs file
	if filepath == "" {
		filepath = "test_logs.txt"
	}

	// Construct the command to execute
	cmdArgs := append(flags, query, filepath)
	log.Printf("Executing grep command with arguments: %v", cmdArgs)
	cmd := exec.Command("grep", cmdArgs...)

	// get the actual filename
	filename := path.Base(strings.ReplaceAll(filepath, `\`, `/`))

	// Execute the command
	output, err := cmd.Output()
	if err != nil {
		// exit status 1: not found is an expected error
		if strings.Contains(err.Error(), "exit status 1") {
			return pb.SearchResult{Filename: filename, LineCount: 0}, nil
		} else {
			log.Printf("Encountered error while executing grep command: %v", err)
			return pb.SearchResult{Filename: filename}, &errors.LogQueryError{Code: errors.ExecutionError, Message: fmt.Sprintf("Error executing grep command: %v", err)}
		}
	}
	log.Printf("Successfully ran grep command on query: %v, with args: %v", query, flags)
	if hasCountFlag(flags) {
		count, err := strconv.Atoi(strings.TrimSpace(string(output)))
		if err != nil {
			return pb.SearchResult{Filename: filename}, &errors.LogQueryError{
				Code:    errors.ExecutionError,
				Message: fmt.Sprintf("Invalid grep count %q: %v", strings.TrimSpace(string(output)), err),
			}
		}
		return pb.SearchResult{Filename: filename, LineCount: int32(count)}, nil
	}

	// Process the output and populate the SearchResult
	// - the last entry in a non-empty output is a newline character
	logs := strings.Split(string(output), "\n")
	logs = logs[:len(logs)-1]
	return pb.SearchResult{Filename: filename, LineCount: int32(len(logs)), Logs: logs}, nil
}

func hasCountFlag(flags []string) bool {
	for _, flag := range flags {
		if flag == "--count" {
			return true
		}
		if strings.HasPrefix(flag, "-") && !strings.HasPrefix(flag, "--") && strings.Contains(flag[1:], "c") {
			return true
		}
	}
	return false
}
