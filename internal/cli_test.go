package mp3

import (
	"bufio"
	"bytes"
	"reflect"
	"strings"
	"testing"

	"MP3-Distributed-Key-Value-Store/mp2/node"
)

func TestCLIFormatsAndInteractiveInput(t *testing.T) {
	input := strings.NewReader("\n" +
		"multiput key vm1,vm2\n" +
		"multiput(key,vm1,vm2)\n" +
		"multiput(key, vm1, vm2)\n" +
		"grep receivedput\n-n\n" +
		"list_mem\n" +
		":q\n" +
		"multiput ignored vm1\n")
	var output bytes.Buffer
	var calls []string
	commands := map[string]Command{
		"multiput": func(args string, _ *bufio.Scanner) {
			calls = append(calls, "multiput "+args)
		},
		"grep": func(args string, in *bufio.Scanner) {
			if !in.Scan() {
				t.Fatal("grep did not receive its interactive flags")
			}
			calls = append(calls, "grep "+args+" flags="+in.Text())
		},
		"list_mem": func(string, *bufio.Scanner) {
			calls = append(calls, "list_mem")
		},
	}
	runCLI(input, &output, commands)
	want := []string{
		"multiput key vm1,vm2",
		"multiput (key,vm1,vm2)",
		"multiput (key, vm1, vm2)",
		"grep receivedput flags=-n",
		"list_mem",
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls = %q, want %q", calls, want)
	}
	if strings.Contains(output.String(), "Not Implemented!") {
		t.Fatalf("valid command was rejected: %s", output.String())
	}
}

func TestMP3CLIRejectsJoinAndLeave(t *testing.T) {
	runtime := &Runtime{Membership: &node.Node{}}
	commands := runtime.Commands()
	for name, command := range commands {
		if command == nil {
			t.Fatalf("command %q has no handler", name)
		}
	}
	for _, name := range []string{"join", "leave"} {
		if _, ok := commands[name]; ok {
			t.Fatalf("fixed MP3 ring exposes %q", name)
		}
	}
	var output bytes.Buffer
	runCLI(strings.NewReader("join\nleave\n"), &output, commands)
	if got := strings.Count(output.String(), "Not Implemented!"); got != 2 {
		t.Fatalf("expected both membership-changing commands to be rejected: %s", output.String())
	}
	if !strings.Contains(output.String(), "Closing input stream") {
		t.Fatalf("CLI did not close on end of input: %s", output.String())
	}
}
