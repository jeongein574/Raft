// Package aidisclosure validates the certification signatures in an AI usage
// disclosure submitted with the project.
package aidisclosure

import (
	"regexp"
	"strings"
)

var certificationHeading = regexp.MustCompile(`(?m)^### \d+\. Certification\s*$`)

// Validate checks the required certification signature.
func Validate(contents []byte) []string {
	var problems []string

	if certificationName(string(contents)) == "" {
		problems = append(problems, "must sign your name under the Certification section")
	}

	return problems
}

func certificationName(disclosure string) string {
	loc := certificationHeading.FindStringIndex(disclosure)
	if loc == nil {
		return ""
	}
	return lineValue(disclosure[loc[1]:], "Name:")
}

func lineValue(text, prefix string) string {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, prefix) {
			return strings.TrimSpace(strings.TrimPrefix(line, prefix))
		}
	}
	return ""
}
