package chsink

import "testing"

func TestSplitStatements(t *testing.T) {
	in := "-- comment\nCREATE TABLE a (x Int8);\n\n-- two\nCREATE TABLE b (y Int8)\n;\n"
	got := splitStatements(in)
	if len(got) != 2 || got[0] != "CREATE TABLE a (x Int8)" || got[1] != "CREATE TABLE b (y Int8)" {
		t.Fatalf("got %q", got)
	}
}
