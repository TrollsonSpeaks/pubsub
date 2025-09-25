package main

import (
    "fmt"
    "log"
    "os"
    "os/signal"
    "time"
    
    amqp "github.com/rabbitmq/amqp091-go"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
    "github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

// GameLog struct for war logs
type GameLog struct {
    CurrentTime time.Time
    Message     string
    Username    string
}

// Handler for game logs
func handlerGameLog(gl GameLog) pubsub.AckType {
    // STEP 2A: Defer printing a new prompt
    defer fmt.Print("> ")
    
    // STEP 2B: Write log to disk - convert our GameLog to routing.GameLog
    routingLog := routing.GameLog{
        CurrentTime: gl.CurrentTime,
        Message:     gl.Message,
        Username:    gl.Username,
    }
    
    gamelogic.WriteLog(routingLog)
    
    log.Printf("Game log from %s: %s", gl.Username, gl.Message)
    
    // Always acknowledge game logs
    return pubsub.Ack
}

func main() {
    fmt.Println("Starting Peril server...")
    
    // Connection setup
    connectionString := "amqp://guest:guest@localhost:5672/"
    conn, err := amqp.Dial(connectionString)
    if err != nil {
        log.Fatalf("Failed to connect to RabbitMQ: %v", err)
    }
    defer conn.Close()
    
    fmt.Println("Successfully connected to RabbitMQ!")
    
    // Create a channel
    ch, err := conn.Channel()
    if err != nil {
        log.Fatalf("Failed to open a channel: %v", err)
    }
    defer ch.Close()
    
    // Declare and bind game_logs queue to topic exchange
    _, _, err = pubsub.DeclareAndBind(
        conn,
        routing.ExchangePerilTopic,
        routing.GameLogSlug,
        fmt.Sprintf("%s.*", routing.GameLogSlug),
        pubsub.Durable,
    )
    if err != nil {
        log.Fatalf("Failed to declare and bind game_logs queue: %v", err)
    }
    
    fmt.Println("Game logs queue created and bound!")
    
    // STEP 2: Subscribe to game logs with wildcard routing key
    err = pubsub.SubscribeGob[GameLog](
        conn,
        routing.ExchangePerilTopic,
        routing.GameLogSlug,
        fmt.Sprintf("%s.*", routing.GameLogSlug), // Wildcard to capture all usernames
        pubsub.Durable,
        handlerGameLog,
    )
    if err != nil {
        log.Fatalf("Failed to subscribe to game logs: %v", err)
    }
    
    fmt.Println("Subscribed to game logs!")
    
    // Print server help
    gamelogic.PrintServerHelp()
    
    // Set up graceful shutdown
    signalChan := make(chan os.Signal, 1)
    signal.Notify(signalChan, os.Interrupt)
    
    // Start infinite loop
    for {
        select {
        case <-signalChan:
            fmt.Println("Shutting down server...")
            return
        default:
        }
        
        words := gamelogic.GetInput()
        if len(words) == 0 {
            continue
        }
        
        command := words[0]
        
        switch command {
        case "pause":
            fmt.Println("Sending pause message...")
            gameState := routing.PlayingState{
                IsPaused: true,
            }
            err = pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, gameState)
            if err != nil {
                log.Printf("Failed to publish pause message: %v", err)
            } else {
                fmt.Println("Pause message sent!")
            }
            
        case "resume":
            fmt.Println("Sending resume message...")
            gameState := routing.PlayingState{
                IsPaused: false,
            }
            err = pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, gameState)
            if err != nil {
                log.Printf("Failed to publish resume message: %v", err)
            } else {
                fmt.Println("Resume message sent!")
            }
            
        case "quit":
            fmt.Println("Exiting...")
            return
            
        default:
            fmt.Printf("I don't understand the command: %s\n", command)
        }
    }
}
