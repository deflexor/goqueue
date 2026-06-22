package main

import (
	"flag"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// queue — очередь сообщений с поддержкой long-poll ожидания.
type queue struct {
	mu      sync.Mutex
	msgs    []string       // накопленные сообщения (FIFO)
	waiters []chan string  // ожидающие GET-запросы (каналы для доставки)
}

// broker — набор именованных очередей.
type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

// getQ возвращает очередь по имени, создавая её при первом обращении.
func (b *broker) getQ(name string) *queue {
	b.mu.Lock()
	q, ok := b.queues[name]
	if !ok {
		q = &queue{}
		b.queues[name] = q
	}
	b.mu.Unlock()
	return q
}

// put добавляет сообщение в очередь. Если есть ожидающие — отдаёт напрямую первому.
func (q *queue) put(msg string) {
	q.mu.Lock()
	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		ch <- msg
		q.mu.Unlock()
		return
	}
	q.msgs = append(q.msgs, msg)
	q.mu.Unlock()
}

// get забирает сообщение из очереди (FIFO).
// При timeout > 0 и пустой очереди блокируется до появления сообщения или таймаута.
func (q *queue) get(timeout time.Duration) (string, bool) {
	q.mu.Lock()
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		q.mu.Unlock()
		return "", false
	}

	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	q.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case msg := <-ch:
		return msg, true
	case <-timer.C:
		// таймаут — удаляем себя из списка ожидающих
		q.mu.Lock()
		for i, w := range q.waiters {
			if w == ch {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		q.mu.Unlock()
		// повторная проверка канала на случай гонки с поставщиком
		select {
		case msg := <-ch:
			return msg, true
		default:
			return "", false
		}
	}
}

func main() {
	port := flag.Int("port", 8080, "порт для HTTP-сервера")
	flag.Parse()

	b := &broker{queues: make(map[string]*queue)}

	// единый обработчик: PUT /queue?v=msg — положить, GET /queue[?timeout=N] — забрать
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		qname := r.URL.Path[1:]  // имя очереди из пути запроса
		q := b.getQ(qname)

		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			q.put(v)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			// разбор опционального таймаута (в секундах)
			var timeout time.Duration
			if t := r.URL.Query().Get("timeout"); t != "" {
				if n, err := strconv.Atoi(t); err == nil && n > 0 {
					timeout = time.Duration(n) * time.Second
				}
			}
			msg, ok := q.get(timeout)
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(msg))

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	addr := fmt.Sprintf(":%d", *port)
	http.ListenAndServe(addr, nil)
}
