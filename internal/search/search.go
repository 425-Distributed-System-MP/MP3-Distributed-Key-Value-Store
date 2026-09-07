package search

import (
	"Distributed-Log-Querier/internal/errors"
	"fmt"
	"log"
	"regexp"
	"strings"
)

func validateSearchParams(query string, flags []string) error {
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