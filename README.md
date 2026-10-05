# Fall 2026 Project 2: Raft

This repository contains the student-facing starter code for Project 2 (15-440/15-640).

## Layout

```text
src/github.com/cmu440/
  raft/       Raft implementation, public tests, and AI disclosure form
  rpc/        RPC library used by the Raft implementation
```

## Running the tests

From `src/github.com/cmu440/raft/`:

```sh
go test
go test -race
```

The starter implementation is in `raft.go.starter`. Rename or copy it to `raft.go`
when beginning your implementation, as appropriate for the course instructions.

## AI tool usage disclosure

Complete `AI_DISCLOSURE.md` in the `raft` directory according to the course
instructions.

## Go version

Use the Go version specified in `src/github.com/cmu440/go.mod`.
