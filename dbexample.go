package main

import (
	"context"
	"fmt"
	"time"
	"trace-service/app/config"
	"trace-service/app/domain/trace"
)

func main() {

	fmt.Println("Opening a DB Connection")

	db, err := config.Open(config.Config{
		User:       "root",
		Host:       "localhost:26257",
		Name:       "trace",
		DisableTLS: true,
	})

	if err != nil {
		fmt.Printf("connecting to db: %v", err)
	}

	log, _ := config.New("Test-Service")

	tce := trace.NewCore(log, db)

	//attributes := cmd.Attributes{
	//	{Key: "1", Value: "A"},
	//	{Key: "2", Value: "B"},
	//	{Key: "3", Value: "C"},
	//	{Key: "4", Value: "D"},
	//	{Key: "5", Value: "E"},
	//}
	//
	//nt := cmd.NewTrace{
	//	ID:         "123446785858",
	//	Timestamp:  time.Now(),
	//	Attributes: attributes,
	//}
	//
	//cmd, err := tce.Create(context.Background(), nt, time.Now())
	//
	//if err != nil {
	//	fmt.Printf("Error in inserting the record into db %v", err)
	//} else {
	//	fmt.Println(cmd)
	//}

	startTimeStamp := time.Now().Add(-500 * time.Hour)
	endTimeStamp := time.Now()

	fmt.Println(startTimeStamp.UnixMilli())
	fmt.Println(endTimeStamp.UnixMilli())

	traceIds, err := tce.QueryByTimeStampAndKeyValue(context.Background(), startTimeStamp, endTimeStamp, "1", "A")

	if err != nil {
		fmt.Printf("Error in querying the data from Db %v", err)
	}

	fmt.Println(traceIds)

	defer func() {
		fmt.Println("Closing the DB Connection")
		db.Close()
	}()
}
