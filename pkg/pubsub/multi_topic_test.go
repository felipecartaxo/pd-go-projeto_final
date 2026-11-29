package pubsub

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/felipecartaxo/pd-go-projeto_final/internal/protocol"
)

func TestClientSupportsMultipleTopicsInOneSession(t *testing.T) {
	broker, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	stop := make(chan struct{})
	defer close(stop)
	observedAddr := make(chan *net.UDPAddr, 8)
	published := make(chan protocol.Envelope, 2)
	go func() {
		buffer := make([]byte, protocol.MaxDatagramSize+1)
		for {
			_ = broker.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
			n, addr, readErr := broker.ReadFromUDP(buffer)
			if readErr != nil {
				select {
				case <-stop:
					return
				default:
					continue
				}
			}
			env, decodeErr := protocol.Decode(buffer[:n])
			if decodeErr != nil {
				continue
			}
			select {
			case observedAddr <- addr:
			default:
			}
			if env.Type == protocol.TypePublish {
				published <- env
				continue
			}
			reply := protocol.Envelope{Version: protocol.Version1, Type: protocol.TypeOK, RequestID: env.RequestID, ClientID: env.ClientID}
			data, _ := protocol.Encode(reply)
			_, _ = broker.WriteToUDP(data, addr)
		}
	}()

	client, err := NewClient(Config{
		Brokers:              [2]string{broker.LocalAddr().String(), broker.LocalAddr().String()},
		ClientID:             "multi-topic-client",
		ControlRetryInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := client.Subscribe(ctx, "auction")
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.Subscribe(ctx, "results")
	if err != nil {
		t.Fatal(err)
	}

	firstID, err := client.Publish(ctx, "auction", []byte(`{"bid":1}`))
	if err != nil {
		t.Fatal(err)
	}
	secondID, err := client.Publish(ctx, "results", []byte(`{"winner":"a"}`))
	if err != nil {
		t.Fatal(err)
	}
	seenTopics := make(map[string]string)
	for range 2 {
		select {
		case env := <-published:
			seenTopics[env.Topic] = env.MessageID
		case <-ctx.Done():
			t.Fatal("timed out waiting for publications")
		}
	}
	if seenTopics["auction"] != firstID || seenTopics["results"] != secondID {
		t.Fatalf("published topic IDs = %v, want auction=%q results=%q", seenTopics, firstID, secondID)
	}

	var addr *net.UDPAddr
	select {
	case addr = <-observedAddr:
	case <-ctx.Done():
		t.Fatal("timed out waiting for client UDP address")
	}
	for _, delivery := range []protocol.Envelope{
		{Version: protocol.Version1, Type: protocol.TypeDeliver, ClientID: "multi-topic-client", Topic: "auction", MessageID: "auction-1", Payload: []byte(`{"bid":1}`)},
		{Version: protocol.Version1, Type: protocol.TypeDeliver, ClientID: "multi-topic-client", Topic: "results", MessageID: "results-1", Payload: []byte(`{"winner":"a"}`)},
	} {
		data, encodeErr := protocol.Encode(delivery)
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		if _, writeErr := broker.WriteToUDP(data, addr); writeErr != nil {
			t.Fatal(writeErr)
		}
	}

	for _, expected := range []struct {
		topic string
		ch    <-chan Message
		id    string
	}{{topic: "auction", ch: first, id: "auction-1"}, {topic: "results", ch: second, id: "results-1"}} {
		select {
		case message := <-expected.ch:
			if message.Topic != expected.topic || message.MessageID != expected.id {
				t.Fatalf("message = %#v, want topic=%q id=%q", message, expected.topic, expected.id)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for topic %q delivery", expected.topic)
		}
	}
}
