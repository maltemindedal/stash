package test

import (
	"os"
	"path/filepath"
	"testing"
)

// TestAgentSkillsDirectoryHoldsOnlySkillsWrittenForThisRepo fails when a
// generic skill is vendored into .agents/skills or a skills-lock.json is
// added. The owner installs skills globally; vendored copies were removed
// twice, last in f6e2ace.
func TestAgentSkillsDirectoryHoldsOnlySkillsWrittenForThisRepo(t *testing.T) {
	repoSkills := map[string]bool{"verify-stash": true}

	if _, err := os.Stat(filepath.Join(repoRoot, "skills-lock.json")); err == nil {
		t.Error("skills-lock.json is checked in: skills are installed globally, not locked per repo")
	}
	entries, err := os.ReadDir(filepath.Join(repoRoot, ".agents", "skills"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !repoSkills[e.Name()] {
			t.Errorf(".agents/skills/%s is not a skill written for this repo: install generic skills globally, or add it to repoSkills in %s if it was written for Stash", e.Name(), "test/agent_skills_test.go")
		}
	}
}

// TestEveryAgentSkillIsLinkedForClaudeCode fails when a skill in
// .agents/skills has no .claude/skills link, or a link points anywhere
// else. Claude Code loads project skills only from .claude/skills, so a
// skill without its link is invisible to it.
func TestEveryAgentSkillIsLinkedForClaudeCode(t *testing.T) {
	skills, err := os.ReadDir(filepath.Join(repoRoot, ".agents", "skills"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	links, err := os.ReadDir(filepath.Join(repoRoot, ".claude", "skills"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	linked := map[string]bool{}
	for _, l := range links {
		linked[l.Name()] = true
		path := filepath.Join(".claude", "skills", l.Name())
		want := filepath.Join("..", "..", ".agents", "skills", l.Name())
		got, err := os.Readlink(filepath.Join(repoRoot, path))
		if err != nil {
			t.Errorf("%s is not a symlink: link it to %s instead of copying the skill", path, want)
			continue
		}
		if got != want {
			t.Errorf("%s points to %s, want %s", path, got, want)
		}
	}
	for _, s := range skills {
		if !linked[s.Name()] {
			t.Errorf(".agents/skills/%s has no link in .claude/skills: run ln -s ../../.agents/skills/%s .claude/skills/%s", s.Name(), s.Name(), s.Name())
		}
	}
}
