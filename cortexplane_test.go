package main

import (
	"testing"
	"time"
)

func TestPickMachine(t *testing.T) {
	fast := &machine{report: report{Name: "fast", Read: 850, Write: 85}}
	slow := &machine{report: report{Name: "slow", Read: 75, Write: 50}}
	g := &gateway{machines: map[string]*machine{"fast": fast, "slow": slow}}
	c := &chat{answer: 50, current: slow, files: map[*machine]state{slow: {Tokens: 4000}}}
	check := func(queue time.Duration, want *machine) {
		slow.queue = queue
		if got, _ := g.pickMachine(c, 4020); got != want {
			t.Errorf("queue %v: picked %s, want %s", queue, got.Name, want.Name)
		}
	}
	check(0, slow)
	check(4500*time.Millisecond, slow)
	check(7*time.Second, fast)
}

func TestWorthCopying(t *testing.T) {
	from := &machine{report: report{TokenSize: 28.7e3}}
	slow := &machine{report: report{Read: 75}}
	fast := &machine{report: report{Read: 850}}
	g := &gateway{speeds: map[link]float64{{from, slow}: 2.5e6, {from, fast}: 2.5e6}}
	if !g.worthCopying(from, slow) || g.worthCopying(from, fast) {
		t.Error("over the internet, only the slow machine should get a copy")
	}
}
