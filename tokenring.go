package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"
)

// Token представляет структуру токена для передачи по кольцу
type Token struct {
	Data       string    // Данные сообщения
	Receiver   string    // Хэш идентификатора получателя (SHA256)
	TTL        int       // Время жизни токена
	SenderID   int       // ID отправителя для логов
	ReceiverID int       // ID получателя для логов
	CreatedAt  time.Time // Время создания для логов
}

// Node представляет узел в кольце TokenRing
type Node struct {
	ID        int           // Порядковый номер узла
	In        chan Token    // Канал для получения токена от предыдущего узла
	Out       chan Token    // Канал для отправки токена следующему узлу
	TotalNodes int          // Общее количество узлов в кольце
	StopChan  chan struct{} // Канал для остановки узла
}

// computeHash вычисляет SHA256 хэш от порядкового номера узла
func computeHash(id int) string {
	data := []byte(fmt.Sprintf("%d", id))
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

// run запускает узел для обработки токенов
func (n *Node) run(wg *sync.WaitGroup, logChan chan string) {
	defer wg.Done()
	
	logChan <- fmt.Sprintf("Узел %d запущен, хэш: %s", n.ID, computeHash(n.ID))

	for {
		select {
		case <-n.StopChan:
			logChan <- fmt.Sprintf("Узел %d остановлен", n.ID)
			return
		case token, ok := <-n.In:
			// Проверяем, не закрыт ли канал
			if !ok {
				logChan <- fmt.Sprintf("Узел %d: входной канал закрыт", n.ID)
				return
			}

			// Получили токен, проверяем TTL
			if token.TTL <= 0 {
				logChan <- fmt.Sprintf("[TTL=0] Узел %d: токен от узла %d для узла %d истек",
					n.ID, token.SenderID, token.ReceiverID)
				continue
			}

			// Уменьшаем TTL
			token.TTL--

			// Логируем получение токена
			latency := time.Since(token.CreatedAt).Milliseconds()
			logChan <- fmt.Sprintf("[TTL=%d] Узел %d: получен токен от узла %d для узла %d (данные: '%s', задержка: %d мс)",
				token.TTL+1, n.ID, token.SenderID, token.ReceiverID, token.Data, latency)

			// Проверяем, является ли этот узел получателем
			myHash := computeHash(n.ID)
			if token.Receiver == myHash {
				// Мы получатель!
				logChan <- fmt.Sprintf("✓ Узел %d получил сообщение: '%s' от узла %d",
					n.ID, token.Data, token.SenderID)

				// Ждем для имитации обработки
				time.Sleep(time.Duration(rand.Intn(100)+50) * time.Millisecond)

				// Генерируем новое сообщение для произвольного получателя
				newToken := n.generateNewToken()
				if newToken != nil {
					// Отправляем новое сообщение в кольцо с проверкой остановки
					select {
					case <-n.StopChan:
						logChan <- fmt.Sprintf("Узел %d: отмена отправки, завершение работы", n.ID)
						return
					case n.Out <- *newToken:
						logChan <- fmt.Sprintf("→ Узел %d отправляет новое сообщение узлу %d (данные: '%s', TTL: %d)",
							n.ID, newToken.ReceiverID, newToken.Data, newToken.TTL)
					}
				}
			} else {
				// Мы не получатель, передаем токен дальше с проверкой остановки
				select {
				case <-n.StopChan:
					logChan <- fmt.Sprintf("Узел %d: отмена передачи токена, завершение работы", n.ID)
					return
				case n.Out <- token:
					logChan <- fmt.Sprintf("→ Узел %d передает токен дальше (осталось TTL: %d)",
						n.ID, token.TTL)
				}
			}
		}
	}
}

// generateNewToken генерирует новый токен со случайным получателем
func (n *Node) generateNewToken() *Token {
	// Выбираем случайного получателя (исключая себя)
	var receiverID int
	for {
		receiverID = rand.Intn(n.TotalNodes)
		if receiverID != n.ID {
			break
		}
	}

	// Генерируем случайные данные
	data := fmt.Sprintf("Сообщение от узла %d", n.ID)
	
	// Вычисляем хэш получателя
	receiverHash := computeHash(receiverID)

	// Устанавливаем начальный TTL
	initialTTL := n.TotalNodes * 2

	return &Token{
		Data:       data,
		Receiver:   receiverHash,
		TTL:        initialTTL,
		SenderID:   n.ID,
		ReceiverID: receiverID,
		CreatedAt:  time.Now(),
	}
}

// logger запускает горутину для логирования сообщений
func logger(logChan chan string, wg *sync.WaitGroup) {
	defer wg.Done()
	
	for msg := range logChan {
		fmt.Printf("[%s] %s\n", time.Now().Format("15:04:05.000"), msg)
	}
}

func main() {
	// Парсим аргументы командной строки
	var nodeCount int
	flag.IntVar(&nodeCount, "nodes", 5, "Количество узлов в кольце")
	flag.Parse()

	if nodeCount < 2 {
		log.Fatal("Количество узлов должно быть не менее 2")
	}

	// Инициализируем генератор случайных чисел
	rand.Seed(time.Now().UnixNano())

	// Создаем каналы для узлов
	channels := make([]chan Token, nodeCount)
	for i := 0; i < nodeCount; i++ {
		channels[i] = make(chan Token, 1)
	}

	// Создаем WaitGroup для узлов и логгера
	var nodesWg sync.WaitGroup
	var loggerWg sync.WaitGroup
	
	logChan := make(chan string, 100)
	stopChans := make([]chan struct{}, nodeCount)

	// Запускаем логгер
	loggerWg.Add(1)
	go logger(logChan, &loggerWg)

	logChan <- fmt.Sprintf("=== TokenRing эмулятор запущен с %d узлами ===", nodeCount)

	// Запускаем узлы
	for i := 0; i < nodeCount; i++ {
		stopChans[i] = make(chan struct{})
		
		node := &Node{
			ID:         i,
			In:         channels[i],
			Out:        channels[(i+1)%nodeCount],
			TotalNodes: nodeCount,
			StopChan:   stopChans[i],
		}

		nodesWg.Add(1)
		go node.run(&nodesWg, logChan)
	}

	// Даем узлам время на инициализацию
	time.Sleep(500 * time.Millisecond)

	// Основной поток отправляет первое сообщение в узел 1
	firstReceiver := 1
	if firstReceiver >= nodeCount {
		firstReceiver = nodeCount - 1
	}
	
	firstReceiverHash := computeHash(firstReceiver)
	
	initialToken := Token{
		Data:       "Первое сообщение от основного потока",
		Receiver:   firstReceiverHash,
		TTL:        nodeCount * 2,
		SenderID:   -1,
		ReceiverID: firstReceiver,
		CreatedAt:  time.Now(),
	}

	logChan <- fmt.Sprintf("★ Основной поток отправляет первое сообщение узлу %d (данные: '%s', TTL: %d)",
		firstReceiver, initialToken.Data, initialToken.TTL)

	// Отправляем сообщение в кольцо через узел 0
	channels[0] <- initialToken

	// Ждем некоторое время работы эмуляции
	logChan <- fmt.Sprintf("Эмуляция работает 15 секунд...")
	time.Sleep(15 * time.Second)

	// =========================
	// КОРРЕКТНОЕ ЗАВЕРШЕНИЕ:
	// =========================
	logChan <- "Инициирована остановка узлов..."

	// 1. Отправляем сигнал остановки всем узлам
	for _, stopChan := range stopChans {
		close(stopChan)
	}

	// 2. Ждем, пока ВСЕ узлы корректно завершат работу
	logChan <- "Ожидание завершения работы узлов..."
	nodesWg.Wait()

	// 3. Теперь можно безопасно закрыть каналы данных
	//    (в них больше никто не пишет и не читает)
	for _, ch := range channels {
		close(ch)
	}

	// 4. Закрываем канал логов и ждем завершения логгера
	close(logChan)
	loggerWg.Wait()

	fmt.Printf("[%s] === Эмуляция завершена корректно ===\n", time.Now().Format("15:04:05.000"))
}