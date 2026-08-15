package cmd

import (
	"sync"
	"testing"
)

// TestAddCommands_Concurrent tests that AddCommands is thread-safe
// Bug #4708: AddCommands/ResetCommands not thread-safe (data races detected)
func TestAddCommands_Concurrent(t *testing.T) {
	var wg sync.WaitGroup

	// Run AddCommands concurrently to expose race conditions
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ResetCommands()
			AddCommands()
		}()
	}

	wg.Wait()
}
