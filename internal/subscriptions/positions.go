package subscriptions

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

const bufferSize = 16

var ErrSlowSubscriber = errors.New("position subscriber is too slow")

type Subscription struct {
	points chan domain.Position
	done   chan struct{}
	reason error
}

func (sub *Subscription) Points() <-chan domain.Position { return sub.points }

func (sub *Subscription) Done() <-chan struct{} { return sub.done }

func (sub *Subscription) Err() error {
	<-sub.done
	return sub.reason
}

type Positions struct {
	mu     sync.Mutex
	byTrip map[uuid.UUID]map[*Subscription]struct{}
	closed bool
}

func New() *Positions {
	return &Positions{byTrip: make(map[uuid.UUID]map[*Subscription]struct{})}
}

func (hub *Positions) Subscribe(id uuid.UUID) (*Subscription, func()) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	sub := &Subscription{points: make(chan domain.Position, bufferSize), done: make(chan struct{})}
	if hub.closed {
		close(sub.done)
		return sub, func() {}
	}
	if hub.byTrip[id] == nil {
		hub.byTrip[id] = make(map[*Subscription]struct{})
	}
	hub.byTrip[id][sub] = struct{}{}
	return sub, func() {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		if _, exists := hub.byTrip[id][sub]; exists {
			hub.remove(id, sub, nil)
		}
	}
}

func (hub *Positions) remove(id uuid.UUID, sub *Subscription, reason error) {
	delete(hub.byTrip[id], sub)
	if len(hub.byTrip[id]) == 0 {
		delete(hub.byTrip, id)
	}
	sub.reason = reason
	close(sub.done)
}

func (hub *Positions) Publish(point domain.Position) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	for sub := range hub.byTrip[point.TripID] {
		select {
		case sub.points <- point:
		default:
			hub.remove(point.TripID, sub, ErrSlowSubscriber)
		}
	}
}

func (hub *Positions) Finish(id uuid.UUID) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	for sub := range hub.byTrip[id] {
		hub.remove(id, sub, nil)
	}
}

func (hub *Positions) Close() {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	hub.closed = true
	for id, subscribers := range hub.byTrip {
		for sub := range subscribers {
			hub.remove(id, sub, nil)
		}
	}
}
