package subscriptions

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	hub := New()
	id := uuid.New()
	fast, removeFast := hub.Subscribe(id)
	defer removeFast()
	slow, removeSlow := hub.Subscribe(id)
	defer removeSlow()

	for i := range bufferSize + 1 {
		point := domain.Position{ID: int64(i), TripID: id}
		hub.Publish(point)
		select {
		case received := <-fast.Points():
			if received != point {
				t.Fatalf("fast subscriber received: %+v", received)
			}
		default:
			t.Fatal("fast subscriber did not receive an update")
		}
	}
	select {
	case <-slow.Done():
		if !errors.Is(slow.Err(), ErrSlowSubscriber) {
			t.Fatalf("unexpected slow subscriber closure: %v", slow.Err())
		}
	default:
		t.Fatal("slow subscriber was not disconnected")
	}
	hub.Close()
	select {
	case <-fast.Done():
	default:
		t.Fatal("subscription survived hub shutdown")
	}
}
