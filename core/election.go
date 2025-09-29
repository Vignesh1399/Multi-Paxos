package core

import (
	"log"
	"math/rand"
	"time"
)

func randomElectionTimeout() time.Duration {
	rand.New(rand.NewSource(time.Now().UnixNano()))
	return time.Duration(rand.Intn(300)+300) * time.Millisecond
}

func (s *PaxosServer) ResetElectionTimer() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.ElectionTimer != nil {
		s.ElectionTimer.Stop()
	}
	s.ElectionTimer = time.AfterFunc(randomElectionTimeout(), func() {
		//s.State = Candidate
		log.Println("Election timeout, starting new election")
	})
}
