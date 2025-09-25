package pubsub

import (
	"bytes"
    "context"
    "encoding/gob"
    "encoding/json"
    "log"
    
    amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType int

const (
    Durable SimpleQueueType = iota
    Transient
)

type AckType int

const (
    Ack AckType = iota
    NackRequeue
    NackDiscard
)

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	err := enc.Encode(val)
	if err != nil {
		return err
	}

	err = ch.PublishWithContext(
		context.Background(),
		exchange,
		key,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/gob",
			Body:        buf.Bytes(),
		},
	)

	return err
}

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
    jsonBytes, err := json.Marshal(val)
    if err != nil {
        return err
    }
    
    err = ch.PublishWithContext(
        context.Background(),
        exchange,
        key,
        false,
        false,
        amqp.Publishing{
            ContentType: "application/json",
            Body:        jsonBytes,
        },
    )
    
    return err
}

func DeclareAndBind(
    conn *amqp.Connection,
    exchange,
    queueName,
    key string,
    queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
    
    ch, err := conn.Channel()
    if err != nil {
        return nil, amqp.Queue{}, err
    }
    
    args := amqp.Table{
        "x-dead-letter-exchange": "peril_dlx", // Dead letter exchange name
    }
    
    queue, err := ch.QueueDeclare(
        queueName,                    
        queueType == Durable,         
        queueType == Transient,       
        queueType == Transient,       
        false,                        
        args,                         // Pass the dead letter exchange configuration
    )
    if err != nil {
        ch.Close()
        return nil, amqp.Queue{}, err
    }
    
    err = ch.QueueBind(
        queue.Name, 
        key,        
        exchange,   
        false,      
        nil,        
    )
    if err != nil {
        ch.Close()
        return nil, amqp.Queue{}, err
    }
    
    return ch, queue, nil
}

func subscribe[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
	unmarshaller func([]byte) (T, error),
) error {
	ch, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	err = ch.Qos(
		10,
		0,
		false,
	)
	if err != nil {
		return err
	}

	deliveries, err := ch.Consume(
		queueName,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	go func() {
		for delivery := range deliveries {
			message, err := unmarshaller(delivery.Body)
			if err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				delivery.Ack(false)
				continue
			}

			ackType := handler(message)

			switch ackType {
			case Ack:
				log.Println("Acknowledging message")
				delivery.Ack(false)
			case NackRequeue:
				log.Println("Nacking message with requeue")
				delivery.Nack(false, true)
			case NackDiscard:
				log.Println("Nacking message without requeue (discard)")
				delivery.Nack(false, false)
			default:
				log.Printf("Unknown ack type: %v, defaulting to Ack", ackType)
				delivery.Ack(false)
			}
		}
	}()

	return nil
}

func jsonUnmarshaller[T any](data []byte) (T, error) {
	var message T
	err := json.Unmarshal(data, &message)
	return message, err
}

func gobUnmarshaller[T any](data []byte) (T, error) {
	var message T
	buf := bytes.NewBuffer(data)
	dec := gob.NewDecoder(buf)
	err := dec.Decode(&message)
	return message, err
}

func SubscribeJSON[T any](
    conn *amqp.Connection,
    exchange,
    queueName,
    key string,
    queueType SimpleQueueType,
    handler func(T) AckType,
) error {
    return subscribe(conn, exchange, queueName, key, queueType, handler, jsonUnmarshaller[T])
    }

    func SubscribeGob[T any](
    	conn *amqp.Connection,
    	exchange,
    	queueName,
    	key string,
    	queueType SimpleQueueType,
    	handler func(T) AckType,
    ) error {
    	return subscribe(conn, exchange, queueName, key, queueType, handler, gobUnmarshaller[T])
    }
