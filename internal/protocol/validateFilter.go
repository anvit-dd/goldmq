package protocol

import (
	"errors"
	"strings"
)

func ValidateFilter(filter string) (bool, error) {
	if filter == "" {
		return false, errors.New("filter cannot be empty")
	}

	filterParts := strings.Split(filter, "/")
	for i, part := range filterParts {
		if part == "+" {
			continue
		}
		if part == "#" {
			if i < len(filterParts)-1 {
				return false, errors.New("# can only be used at last level")
			}
			continue
		}
		if strings.Contains(part, "+") || strings.Contains(part, "#") {
			return false, errors.New("+ and # must be whole levels")
		}
	}
	return true, nil
}
