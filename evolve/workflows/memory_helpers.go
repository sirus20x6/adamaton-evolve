package workflows

import "github.com/sirus20x6/adamomaton-evolve/evolve/activities"

// summarisePromptForMemory builds a short query string from the parent
// + system message. We can't run the embedder inside the deterministic
// workflow body, so we just trim to a manageable length and let
// QueryInsights do the actual embedding. The bias is intentional: the
// system message captures domain ("optimise GPU matmul kernels") and
// the parent's first lines capture the specific task.
func summarisePromptForMemory(parentSource, systemMessage string) string {
	var b []byte
	if systemMessage != "" {
		if len(systemMessage) > 400 {
			b = append(b, systemMessage[:400]...)
		} else {
			b = append(b, systemMessage...)
		}
		b = append(b, '\n')
	}
	if len(parentSource) > 600 {
		b = append(b, parentSource[:600]...)
	} else {
		b = append(b, parentSource...)
	}
	return string(b)
}

// formatMemorySnippets concatenates QueryInsights hits into a markdown
// blob the mutator can stage as memory.md. Sources are tagged so the
// LLM can weight insight (= what we discovered) vs corpus (= human-
// written docs).
func formatMemorySnippets(snippets []activities.MemorySnippet) string {
	if len(snippets) == 0 {
		return ""
	}
	var b []byte
	b = append(b, "# Relevant priors\n\n"...)
	for _, s := range snippets {
		b = append(b, "## ["...)
		b = append(b, s.Source...)
		b = append(b, "] "...)
		b = append(b, s.Title...)
		b = append(b, '\n', '\n')
		b = append(b, s.Body...)
		b = append(b, "\n\n"...)
	}
	return string(b)
}
