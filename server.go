package main

import (
	"fmt"
	"net"
	"sync"
	"time"
)

type Server struct {
	Ip        string
	Port      int
	Onlinemap map[string]*User
	maplock   sync.RWMutex
	Message   chan string
}


func NewServer(ip string, port int) *Server {
	return &Server{Ip: ip, Port: port, Onlinemap: make(map[string]*User), Message: make(chan string)}
}

func (this *Server) BroadCast(user *User, msg string) {
	sendmsg := "[" + user.Addr + "] " + user.Name + " : " + msg
	this.Message <- sendmsg
}

func (this *Server) Listenmsg() {
	for {
		msg := <-this.Message
		this.maplock.Lock()
		for _, user := range this.Onlinemap {
			user.C <- msg
		}
		this.maplock.Unlock()
	}
}

func (this *Server) Handler(conn net.Conn) {
	fmt.Println("new connection")

	user := NewUser(conn, this)
	user.Online()
	go user.GoMessage()

	for {
		select {
		case <-user.Islive:
			//Islive 输入时会重新判断所有条件，重置计时器
		case <-time.After(time.Second * 100):
			user.C <- "Timeout. You have been forcibly logged off."
			close(user.Islive)
			close(user.C)
			return
		}
	}

}

func (this *Server) Start() {
	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", this.Ip, this.Port))
	if err != nil {
		fmt.Println("net listener err ", err)
		return
	}
	defer listener.Close()
	go this.Listenmsg()
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("accept err ", err)
		}

		go this.Handler(conn)

	}

}
