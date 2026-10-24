//
// raft.go
// =======
// Write your code in this file
// We will use the original version of all other
// files for testing
//

package raft

//
// API
// ===
// This is an outline of the API that your raft implementation should
// expose.
//
// rf = NewPeer(...)
//   Create a new Raft server.
//
// rf.PutCommand(command interface{}) (index, term, isleader)
//   PutCommand agreement on a new log entry
//
// rf.GetState() (me, term, isLeader)
//   Ask a Raft peer for "me" (see line 58), its current term, and whether it thinks it
//   is a leader
//
// ApplyCommand
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyCommand to the service (e.g. tester) on the
//   same server, via the applyCh channel passed to NewPeer()
//

import (
	"fmt"
	"io/ioutil"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"

	"github.com/cmu440/rpc"
)

// Set to false to disable debug logs completely
// Make sure to set kEnableDebugLogs to false before submitting
const kEnableDebugLogs = false

// Set to true to log to stdout instead of file
const kLogToStdout = true

// Change this to output logs to a different directory
const kLogOutputDir = "./raftlogs/"

// Timing settings, at most 10 heartbeats per second and re-election within 5s.
const (
	heartbeatInterval  = 110 * time.Millisecond
	minElectionTimeout = 800 * time.Millisecond
	maxElectionTimeout = 1200 * time.Millisecond
	timerCheckInterval = 10 * time.Millisecond
)

// The three roles a peer can have.
const (
	Follower = iota
	Candidate
	Leader
)

// ApplyCommand
// ========
//
// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyCommand to the service (or
// tester) on the same server, via the applyCh passed to NewPeer()
type ApplyCommand struct {
	Index   int
	Command interface{}
}

// A single entry in the replicated log.
type LogEntry struct {
	Term    int
	Command interface{}
}

// Raft struct
// ===========
//
// A Go object implementing a single Raft peer
type Raft struct {
	mux   sync.Mutex       // Lock to protect shared access to this peer's state
	peers []*rpc.ClientEnd // RPC end points of all peers
	me    int              // this peer's index into peers[]
	// You are expected to create reasonably clear log files before asking a
	// debugging question on Edstem or OH. Use of this logger is optional, and
	// you are free to remove it completely.
	logger *log.Logger // We provide you with a separate logger per peer.

	role        int        // Follower, Candidate or Leader
	currentTerm int        // latest term seen
	votedFor    int        // who we voted for in currentTerm, -1 if nobody
	log         []LogEntry // log[0] is an empty placeholder; real entries start at 1

	commitIndex int // highest log index known to be committed
	lastApplied int // highest log index applied to the state machine

	nextIndex  []int // next log index to send to each peer, leader only
	matchIndex []int // highest log index copied to each peer, leader only

	votesReceived    int               // votes collected in the current election
	electionDeadline time.Time         // start an election if no leader is heard from by then
	applyCh          chan ApplyCommand // where committed entries are delivered
	stopped          bool              // set when the tester stops this peer
}

// GetState
// ==========
//
// Return "me", current term and whether this peer
// believes it is the leader
func (rf *Raft) GetState() (int, int, bool) {
	rf.mux.Lock()
	defer rf.mux.Unlock()

	var me int
	var term int
	var isleader bool
	me = rf.me
	term = rf.currentTerm
	isleader = rf.role == Leader
	return me, term, isleader
}

// RequestVoteArgs
// ===============
//
// Example RequestVote RPC arguments structure.
//
// # Please note: Field names must start with capital letters!
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply
// ================
//
// Example RequestVote RPC reply structure.
//
// # Please note: Field names must start with capital letters!
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// RequestVote
// ===========
//
// Example RequestVote RPC handler
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mux.Lock()
	defer rf.mux.Unlock()

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}
	alreadyVotedForOther := rf.votedFor != -1 && rf.votedFor != args.CandidateId
	if alreadyVotedForOther || !rf.candidateLogIsUpToDate(args) {
		return
	}

	rf.votedFor = args.CandidateId
	reply.VoteGranted = true
	rf.resetElectionTimer()
	rf.logger.Printf("term %d: voted for %d", rf.currentTerm, args.CandidateId)
}

// sendRequestVote
// ===============
//
// Example code to send a RequestVote RPC to a server.
//
// server int -- index of the target server in
// rf.peers[]
//
// args *RequestVoteArgs -- RPC arguments in args
//
// reply *RequestVoteReply -- RPC reply
//
// The types of args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers)
//
// The rpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost
//
// Call() sends a request and waits for a reply.
//
// If a reply arrives within a timeout interval, Call() returns true;
// otherwise Call() returns false
//
// Thus Call() may not return for a while.
//
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply
//
// Call() is guaranteed to return (perhaps after a delay)
// *except* if the handler function on the server side does not return
//
// Thus there
// is no need to implement your own timeouts around Call()
//
// Please look at the comments and documentation in ../rpc/rpc.go
// for more details
//
// If you are having trouble getting RPC to work, check that you have
// capitalized all field names in the struct passed over RPC, and
// that the caller passes the address of the reply struct with "&",
// not the struct itself
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// PutCommand
// =====
//
// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log
//
// If this server is not the leader, return false.
//
// Otherwise start the agreement and return immediately.
//
// There is no guarantee that this command will ever be committed to
// the Raft log, since the leader may fail or lose an election
//
// The first return value is the index that the command will appear at
// if it is ever committed
//
// The second return value is the current term.
//
// The third return value is true if this server believes it is
// the leader
func (rf *Raft) PutCommand(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// TODO - Your code here (2B)

	return index, term, isLeader
}

// Stop
// ====
//
// The tester calls Stop() when a Raft instance will not
// be needed again
//
// You are not required to do anything
// in Stop(), but it might be convenient to (for example)
// turn off debug output from this instance
func (rf *Raft) Stop() {
	rf.mux.Lock()
	defer rf.mux.Unlock()
	rf.stopped = true
}

// NewPeer
// ====
//
// The service or tester wants to create a Raft server.
//
// The port numbers of all the Raft servers (including this one)
// are in peers[]
//
// This server's port is peers[me]
//
// All the servers' peers[] arrays have the same order
//
// applyCh
// =======
//
// applyCh is a channel on which the tester or service expects
// Raft to send ApplyCommand messages
//
// NewPeer() must return quickly, so it should start Goroutines
// for any long-running work
func NewPeer(peers []*rpc.ClientEnd, me int, applyCh chan ApplyCommand) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me

	if kEnableDebugLogs {
		peerName := peers[me].String()
		logPrefix := fmt.Sprintf("%s ", peerName)
		if kLogToStdout {
			rf.logger = log.New(os.Stdout, peerName, log.Lmicroseconds|log.Lshortfile)
		} else {
			err := os.MkdirAll(kLogOutputDir, os.ModePerm)
			if err != nil {
				panic(err.Error())
			}
			logOutputFile, err := os.OpenFile(fmt.Sprintf("%s/%s.txt", kLogOutputDir, logPrefix), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0755)
			if err != nil {
				panic(err.Error())
			}
			rf.logger = log.New(logOutputFile, logPrefix, log.Lmicroseconds|log.Lshortfile)
		}
		rf.logger.Println("logger initialized")
	} else {
		rf.logger = log.New(ioutil.Discard, "", 0)
	}

	rf.role = Follower
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.resetElectionTimer()

	go rf.runElectionTimer()

	return rf
}

// Starts an election whenever the election deadline passes.
func (rf *Raft) runElectionTimer() {
	for {
		time.Sleep(timerCheckInterval)

		rf.mux.Lock()
		if rf.stopped {
			rf.mux.Unlock()
			return
		}
		if rf.role != Leader && time.Now().After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mux.Unlock()
	}
}

// Becomes a candidate and asks every other peer for a vote.
// Caller must hold rf.mux.
func (rf *Raft) startElection() {
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votesReceived = 1
	rf.resetElectionTimer()
	rf.logger.Printf("term %d: starting election", rf.currentTerm)

	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	for server := range rf.peers {
		if server != rf.me {
			go rf.askForVote(server, args)
		}
	}
}

// Sends one RequestVote RPC and counts the vote if granted.
func (rf *Raft) askForVote(server int, args RequestVoteArgs) {
	reply := RequestVoteReply{}
	if !rf.sendRequestVote(server, &args, &reply) {
		return
	}

	rf.mux.Lock()
	defer rf.mux.Unlock()

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	// Ignore the reply if the election it belongs to is already over.
	if rf.role != Candidate || rf.currentTerm != args.Term {
		return
	}
	if reply.VoteGranted {
		rf.votesReceived++
		if rf.votesReceived > len(rf.peers)/2 {
			rf.becomeLeader()
		}
	}
}

// Reports whether the candidate's log is at least as up to date as ours,
// as described in section 5.4.1 of the Raft paper. Caller must hold rf.mux.
func (rf *Raft) candidateLogIsUpToDate(args *RequestVoteArgs) bool {
	if args.LastLogTerm != rf.lastLogTerm() {
		return args.LastLogTerm > rf.lastLogTerm()
	}
	return args.LastLogIndex >= rf.lastLogIndex()
}

// Sets up leader state and starts sending heartbeats.
// Caller must hold rf.mux.
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for server := range rf.peers {
		rf.nextIndex[server] = rf.lastLogIndex() + 1
		rf.matchIndex[server] = 0
	}
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	rf.logger.Printf("term %d: became leader", rf.currentTerm)

	go rf.runHeartbeats(rf.currentTerm)
}

// Sends heartbeats regularly while we are still leader of term.
func (rf *Raft) runHeartbeats(term int) {
	for {
		rf.mux.Lock()
		stillLeader := !rf.stopped && rf.role == Leader && rf.currentTerm == term
		if !stillLeader {
			rf.mux.Unlock()
			return
		}
		for server := range rf.peers {
			if server != rf.me {
				go rf.sendHeartbeat(server, rf.makeAppendEntriesArgs(server))
			}
		}
		rf.mux.Unlock()

		time.Sleep(heartbeatInterval)
	}
}

// Builds the AppendEntries arguments for one peer.
// Caller must hold rf.mux.
func (rf *Raft) makeAppendEntriesArgs(server int) AppendEntriesArgs {
	prevIndex := rf.nextIndex[server] - 1
	return AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.log[prevIndex].Term,
		LeaderCommit: rf.commitIndex,
	}
}

// Sends one AppendEntries RPC and steps down if the reply shows a newer term.
func (rf *Raft) sendHeartbeat(server int, args AppendEntriesArgs) {
	reply := AppendEntriesReply{}
	if !rf.sendAppendEntries(server, &args, &reply) {
		return
	}

	rf.mux.Lock()
	defer rf.mux.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
	}
}

// Holds AppendEntries RPC arguments. An empty Entries list is a heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// Holds AppendEntries RPC results.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

// Handles an AppendEntries RPC from the leader.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mux.Lock()
	defer rf.mux.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// The sender is a real leader, so follow it and reset our timer.
	rf.becomeFollower(args.Term)
	rf.resetElectionTimer()

	reply.Term = rf.currentTerm
	reply.Success = true
}

// Sends an AppendEntries RPC and reports whether a reply arrived.
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// Steps down to follower, adopting term if it is newer.
// Caller must hold rf.mux.
func (rf *Raft) becomeFollower(term int) {
	// A leader's old deadline is stale, so give it a fresh one.
	if rf.role == Leader {
		rf.resetElectionTimer()
	}
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
	rf.role = Follower
}

// Picks a new random election deadline.
// Caller must hold rf.mux.
func (rf *Raft) resetElectionTimer() {
	timeoutRange := int64(maxElectionTimeout - minElectionTimeout)
	timeout := minElectionTimeout + time.Duration(rand.Int63n(timeoutRange))
	rf.electionDeadline = time.Now().Add(timeout)
}

// Returns the index of the last log entry. Caller must hold rf.mux.
func (rf *Raft) lastLogIndex() int {
	return len(rf.log) - 1
}

// Returns the term of the last log entry. Caller must hold rf.mux.
func (rf *Raft) lastLogTerm() int {
	return rf.log[rf.lastLogIndex()].Term
}
