package main

import (
    "fmt"
    "log"
    "os"
    "os/signal"
    "strconv"
    "time"
    
    amqp "github.com/rabbitmq/amqp091-go"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

type GameLog struct {
	CurrentTime time.Time
	Message     string
	Username    string
}

func publishGameLog(conn *amqp.Connection, username, message string) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	gameLog := GameLog{
		CurrentTime: time.Now(),
		Message:     message,
		Username:    username,
	}

	routingKey := fmt.Sprintf("%s.%s", routing.GameLogSlug, username)
	return pubsub.PublishGob(ch, routing.ExchangePerilTopic, routingKey, gameLog)
}

// Handler for pause messages
func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
    return func(ps routing.PlayingState) pubsub.AckType {
        defer fmt.Print("> ")
        gs.HandlePause(ps)
        return pubsub.Ack
    }
}

// STEP 1: Updated move handler - no more requeue hell!
func handlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) pubsub.AckType {
    return func(move gamelogic.ArmyMove) pubsub.AckType {
        defer fmt.Print("> ")
        
        // Handle the move
        outcome := gs.HandleMove(move)
        
        // Log the outcome for debugging
        log.Printf("Move outcome: %v", outcome)
        
        // Get current player's username
        currentPlayer := gs.GetPlayerSnap().Username
        
        // If this is the same player who made the move AND outcome is 0 (same player territory)
        if move.Player.Username == currentPlayer && outcome == 0 {
            log.Printf("Same player move into own territory - discarding (player: %s)", currentPlayer)
            return pubsub.NackDiscard
        }
        
        // If this is NOT the same player AND outcome is 2 (war detected)
        if move.Player.Username != currentPlayer && outcome == 2 {
            log.Printf("WAR DETECTED! %s attacking %s - Publishing war message", move.Player.Username, currentPlayer)
            
            // Create connection and channel for publishing war message
            connectionString := "amqp://guest:guest@localhost:5672/"
            conn, err := amqp.Dial(connectionString)
            if err != nil {
                log.Printf("Failed to connect for war message: %v", err)
                // STEP 1A: If publishing fails, NackRequeue
                return pubsub.NackRequeue
            }
            defer conn.Close()
            
            ch, err := conn.Channel()
            if err != nil {
                log.Printf("Failed to create channel for war message: %v", err)
                // STEP 1A: If publishing fails, NackRequeue
                return pubsub.NackRequeue
            }
            defer ch.Close()
            
            // Publish war message with routing key war.username
            warRoutingKey := fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, currentPlayer)
            
            // Create war recognition message
            warMessage := gamelogic.RecognitionOfWar{
                Attacker: move.Player,
                Defender: gamelogic.Player{Username: currentPlayer},
            }
            
            err = pubsub.PublishJSON(ch, routing.ExchangePerilTopic, warRoutingKey, warMessage)
            if err != nil {
                log.Printf("Failed to publish war message: %v", err)
                // STEP 1A: If publishing fails, NackRequeue
                return pubsub.NackRequeue
            }
            
            log.Printf("War message published successfully to %s", warRoutingKey)
            
            // STEP 1B: If publishing succeeds, Ack the message (no more requeue hell!)
            log.Printf("War message published successfully - Acknowledging move")
            return pubsub.Ack
        }
        
        // For safe moves or other valid outcomes, acknowledge
        log.Printf("Acknowledging move from %s with outcome: %v", move.Player.Username, outcome)
        return pubsub.Ack
    }
}

// Updated war handler with game log publishing
func handlerWar(gs *gamelogic.GameState, conn *amqp.Connection) func(gamelogic.RecognitionOfWar) pubsub.AckType {
    return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
        defer fmt.Print("> ")
        
        // Capture winner and loser from HandleWar
        outcome, winner, loser := gs.HandleWar(rw)
        
        log.Printf("War outcome: %v between %s and %s", outcome, rw.Attacker.Username, rw.Defender.Username)
        
        // Create log message based on outcome
        var logMessage string
        currentPlayer := gs.GetPlayerSnap().Username
        
        switch outcome {
        case 0: // Not involved
            log.Printf("Not involved in war - requeuing for another client")
            return pubsub.NackRequeue
            
        case 1: // No units
            logMessage = fmt.Sprintf("War between %s and %s failed: no units in same location", rw.Attacker.Username, rw.Defender.Username)
            log.Printf("No units available - %s", logMessage)
            
        case 2: // Opponent won
            logMessage = fmt.Sprintf("%s won a war against %s", winner, loser)
            log.Printf("Opponent won - %s", logMessage)
            
        case 3: // You won
            logMessage = fmt.Sprintf("%s won a war against %s", winner, loser)
            log.Printf("You won - %s", logMessage)
            
        case 4: // Draw
            logMessage = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
            log.Printf("Draw - %s", logMessage)
            
        default:
            log.Printf("ERROR: Unknown war outcome: %v - discarding", outcome)
            return pubsub.NackDiscard
        }
        
        // Publish game log for all outcomes except "not involved"
        if logMessage != "" {
            log.Printf("Publishing game log: %s", logMessage)
            
            // Create a channel for publishing
            ch, err := conn.Channel()
            if err != nil {
                log.Printf("Failed to create channel for game log: %v", err)
                return pubsub.NackRequeue
            }
            defer ch.Close()
            
            // Create GameLog struct
            gameLog := GameLog{
                CurrentTime: time.Now(),
                Message:     logMessage,
                Username:    currentPlayer,
            }
            
            // Publish to topic exchange with game_logs.username routing key
            routingKey := fmt.Sprintf("%s.%s", routing.GameLogSlug, currentPlayer)
            err = pubsub.PublishGob(ch, routing.ExchangePerilTopic, routingKey, gameLog)
            
            if err != nil {
                log.Printf("Failed to publish game log: %v", err)
                return pubsub.NackRequeue
            }
            
            log.Printf("Game log published successfully to %s", routingKey)
        }
        
        // For outcomes that should be acknowledged
        if outcome == 1 || outcome == 2 || outcome == 3 || outcome == 4 {
            return pubsub.Ack
        }
        
        return pubsub.NackDiscard
    }
}

// Handle move command - publish to exchange
func handleMoveCommand(conn *amqp.Connection, gs *gamelogic.GameState, username string, words []string) error {
    // Handle 2 return values from CommandMove
    moveData, err := gs.CommandMove(words)
    if err != nil {
        log.Printf("CommandMove failed for: %v, error: %v", words, err)
        return err
    }
    
    // Log what CommandMove returned
    log.Printf("CommandMove returned: %+v", moveData)
    
    // Create a channel for publishing
    ch, err := conn.Channel()
    if err != nil {
        return err
    }
    defer ch.Close()
    
    // Publish the move data
    routingKey := fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username)
    err = pubsub.PublishJSON(ch, routing.ExchangePerilTopic, routingKey, moveData)
    if err != nil {
        return err
    }
    
    fmt.Printf("Move published successfully to %s\n", routingKey)
    return nil
}

func main() {
    fmt.Println("Starting Peril client...")
    
    // Connect to RabbitMQ
    connectionString := "amqp://guest:guest@localhost:5672/"
    conn, err := amqp.Dial(connectionString)
    if err != nil {
        log.Fatalf("Failed to connect to RabbitMQ: %v", err)
    }
    defer conn.Close()
    
    fmt.Println("Successfully connected to RabbitMQ!")
    
    // Get username from user
    username, _ := gamelogic.ClientWelcome()
    
    // Create pause queue and bind
    pauseQueueName := fmt.Sprintf("%s.%s", routing.PauseKey, username)
    _, _, err = pubsub.DeclareAndBind(
        conn,
        routing.ExchangePerilDirect,
        pauseQueueName,
        routing.PauseKey,
        pubsub.Transient,
    )
    if err != nil {
        log.Fatalf("Failed to declare and bind pause queue: %v", err)
    }
    
    fmt.Printf("Pause queue %s created and bound!\n", pauseQueueName)
    
    // Create new game state
    gameState := gamelogic.NewGameState(username)
    
    // Subscribe to pause messages
    err = pubsub.SubscribeJSON(
        conn,
        routing.ExchangePerilDirect,
        pauseQueueName,
        routing.PauseKey,
        pubsub.Transient,
        handlerPause(gameState),
    )
    if err != nil {
        log.Fatalf("Failed to subscribe to pause messages: %v", err)
    }
    
    fmt.Println("Subscribed to pause messages!")
    
    // Subscribe to army moves
    moveQueueName := fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, username)
    
    err = pubsub.SubscribeJSON(
        conn,
        routing.ExchangePerilTopic,
        moveQueueName,
        fmt.Sprintf("%s.*", routing.ArmyMovesPrefix),
        pubsub.Transient,
        handlerMove(gameState),
    )
    if err != nil {
        log.Fatalf("Failed to subscribe to army moves: %v", err)
    }
    
    fmt.Println("Subscribed to army moves!")
    
    // STEP 3: Subscribe to war messages using durable queue named "war"
    err = pubsub.SubscribeJSON(
        conn,
        routing.ExchangePerilTopic,
        "war",                                    // Shared queue name
        fmt.Sprintf("%s.*", routing.WarRecognitionsPrefix), // war.* routing pattern
        pubsub.Durable,                          // Durable queue
        handlerWar(gameState, conn),
    )
    if err != nil {
        log.Fatalf("Failed to subscribe to war messages: %v", err)
    }
    
    fmt.Println("Subscribed to war messages!")
    
    // Set up graceful shutdown
    signalChan := make(chan os.Signal, 1)
    signal.Notify(signalChan, os.Interrupt)
    
    // Start REPL loop
    for {
        select {
        case <-signalChan:
            fmt.Println("Shutting down client...")
            return
        default:
        }
        
        words := gamelogic.GetInput()
        if len(words) == 0 {
            continue
        }
        
        command := words[0]
        
        switch command {
        case "spawn":
            gameState.CommandSpawn(words)
            
        case "move":
            err := handleMoveCommand(conn, gameState, username, words)
            if err != nil {
                log.Printf("Failed to handle move command: %v", err)
            }
            
        case "status":
            gameState.CommandStatus()
            
        case "help":
            gamelogic.PrintClientHelp()
            
        case "spam":
        	if len(words) < 2 {
        		fmt.Println("Please specify how many logs to spam, e.g. 'spam 10'")
        		continue
        	}

        	count, err := strconv.Atoi(words[1])
        	if err != nil {
        		fmt.Printf("Invalid number: %s\n", words[1])
        		continue
        	}

        	fmt.Printf("Spamming %d log messages...\n", count)

        	ch, err := conn.Channel()
        	if err != nil {
        		log.Printf("Failed to create channel for spam: %v", err)
        		continue
        	}
        	defer ch.Close()

        	for i := 0; i < count; i++ {
        		message := gamelogic.GetMaliciousLog()

        		gameLog := routing.GameLog{
        			CurrentTime: time.Now(),
        			Message:     message,
        			Username:    username,
        		}

        		routingKey := fmt.Sprintf("%s.%s", routing.GameLogSlug, username)
        		err = pubsub.PublishGob(ch, routing.ExchangePerilTopic, routingKey, gameLog)

        		if err != nil {
        			log.Printf("Failed to publish log %d: %v", i+1, err)
        			continue
        		}

        		if count > 100 && i%(count/10) == 0 {
        			fmt.Printf("Published %d/%d logs...\n", i+1, count)
        		}
        	}

        	fmt.Printf("Successfully spammed %d log messages!\n", count)

        case "quit":
        	gamelogic.PrintQuit()
        	return

        default:
        	fmt.Printf("Unknown command: %s\n", command)
        }
    }
}
