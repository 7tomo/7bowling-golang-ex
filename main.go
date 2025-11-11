package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Client struct {
	ID        int
	PlayTime  time.Duration
	ArriveAt  time.Time
	StartPlay time.Time
	EndPlay   time.Time
}

// Структура для статистики
type Stats struct {
	mu         sync.Mutex
	waiting    int
	playing    int
	finished   int
	totalServed int
}

// Главный диспетчер — управляет дорожками и очередью
func managerRoutine(
	ctx context.Context,
	arrivals <-chan *Client,              // приходящие клиенты
	assignChannels map[int]chan *Client,  // каналы для каждой дорожки
	doneCh <-chan int,                    // сигнал, что дорожка освободилась
	leaveCh chan *Client,                 // ⚡ теперь двунаправленный канал
	usageCh <-chan int,                   // канал для статистики (необязателен)
	stats *Stats,
	scoreboardTick <-chan time.Time,
	finished chan<- struct{},             // уведомление о завершении работы
) {
	queue := make([]*Client, 0)
	freeLanes := make(chan int, len(assignChannels))
	for i := range assignChannels {
		freeLanes <- i
	}

	for {
		select {
		case c, ok := <-arrivals:
			if !ok {
				arrivals = nil // канал закрыт, новых клиентов не будет
			} else {
				fmt.Printf("Клиент %d пришёл.\n", c.ID)
				select {
				case lane := <-freeLanes:
					fmt.Printf("→ Клиент %d сразу назначен на дорожку %d\n", c.ID, lane)
					assignChannels[lane] <- c
					stats.mu.Lock()
					stats.playing++
					stats.mu.Unlock()
				default:
					fmt.Printf("✋ Все дорожки заняты. Клиент %d ждёт в очереди.\n", c.ID)
					queue = append(queue, c)
					stats.mu.Lock()
					stats.waiting++
					stats.mu.Unlock()
				}
			}

		case lane := <-doneCh:
			stats.mu.Lock()
			stats.playing--
			stats.finished++
			stats.mu.Unlock()
			fmt.Printf("✅ Дорожка %d освободилась.\n", lane)
			select {
			case freeLanes <- lane:
			default:
			}

			if len(queue) > 0 {
				next := queue[0]
				queue = queue[1:]
				stats.mu.Lock()
				stats.waiting--
				stats.playing++
				stats.mu.Unlock()

				fmt.Printf("→ Клиент %d назначен с очереди на дорожку %d\n", next.ID, lane)
				assignChannels[lane] <- next
			}

		case c := <-leaveCh:
			fmt.Printf("❌ Клиент %d устал ждать и ушёл.\n", c.ID)
			stats.mu.Lock()
			stats.waiting--
			stats.mu.Unlock()

		case <-scoreboardTick:
			stats.mu.Lock()
			fmt.Printf("📊 Табло: Играют %d | В очереди %d | Завершили %d\n",
				stats.playing, stats.waiting, stats.finished)
			stats.mu.Unlock()

		case <-ctx.Done():
			fmt.Println("⏹ Диспетчер завершает день.")
			close(finished)
			return
		}

		// Завершение дня, если всё обработано
		if arrivals == nil && len(queue) == 0 && stats.playing == 0 {
			fmt.Println("🎳 Все клиенты обслужены. День окончен.")
			close(finished)
			return
		}
	}
}

// Эмуляция дорожки (lane)
func laneRoutine(ctx context.Context, id int, assignCh <-chan *Client, doneCh chan<- int) {
	for {
		select {
		case c := <-assignCh:
			c.StartPlay = time.Now()
			fmt.Printf("🏁 Клиент %d начал игру на дорожке %d\n", c.ID, id)
			time.Sleep(c.PlayTime)
			c.EndPlay = time.Now()
			fmt.Printf("🏆 Клиент %d завершил игру (дорожка %d)\n", c.ID, id)
			doneCh <- id
		case <-ctx.Done():
			return
		}
	}
}

// Эмуляция прихода клиентов
func clientGenerator(ctx context.Context, total int, arrivals chan<- *Client, leaveCh chan *Client) {
	for i := 1; i <= total; i++ {
		select {
		case <-ctx.Done():
			return
		default:
			delay := time.Duration(rand.Intn(1000)) * time.Millisecond
			time.Sleep(delay)

			client := &Client{
				ID:       i,
				PlayTime: time.Duration(rand.Intn(3)+2) * time.Second,
				ArriveAt: time.Now(),
			}

			arrivals <- client

			// Если клиент ждёт слишком долго — уходит
			go func(c *Client) {
				timeout := time.After(5 * time.Second)
				select {
				case <-timeout:
					select {
					case leaveCh <- c:
					case <-ctx.Done():
					}
				case <-ctx.Done():
				}
			}(client)
		}
	}
	close(arrivals)
}

func main() {
	rand.Seed(time.Now().UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const lanesCount = 5
	const totalClients = 8

	arrivals := make(chan *Client)
	doneCh := make(chan int)
	leaveCh := make(chan *Client)
	usageCh := make(chan int)
	scoreboardTick := time.Tick(2 * time.Second)
	finished := make(chan struct{})

	assignChannels := make(map[int]chan *Client)
	for i := 0; i < lanesCount; i++ {
		assignChannels[i] = make(chan *Client)
		go laneRoutine(ctx, i, assignChannels[i], doneCh)
	}

	stats := &Stats{}

	go managerRoutine(ctx, arrivals, assignChannels, doneCh, leaveCh, usageCh, stats, scoreboardTick, finished)
	go clientGenerator(ctx, totalClients, arrivals, leaveCh)

	<-finished
	fmt.Println("🏁 Симуляция завершена.")
}
