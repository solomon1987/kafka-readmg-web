package main

import (
	"encoding/gob"
	"time"
	"fmt"
	"net/http"
	"os"
	"log"
    "html/template"
    "kafka-alert-web/modules"
	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"mime"
	"golang.org/x/time/rate"
	"sync"
    "context"
    "os/signal"
    "syscall"
)

// 定义 session store (这里用 cookie，生产环境可以换 redis/memcached)
var store = sessions.NewCookieStore([]byte("super-secret-key"))

// 注册 gob 类型
func init() {
	gob.Register(map[string]interface{}{})
	store.Options = &sessions.Options{
		Path:     "/",
		Domain:   "", // 关键！让 Cookie 适配 localhost 和 IP
		MaxAge:   3600 * 8,
		HttpOnly: true,
	}
}

// 在主函数前定义日志器
var logger *log.Logger

func init() {
	file, err := os.OpenFile("access.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatal("Cannot open log file: ", err)
	}
	logger = log.New(file, "", log.LstdFlags)
}

func authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 跳过登录和静态文件
		if r.URL.Path == "/login" {
			next.ServeHTTP(w, r)
			return
		}

		session, err := store.Get(r, "session-name")
		if err != nil {
			session.Options.MaxAge = -1
			_ = session.Save(r, w)
			http.Redirect(w, r, "/login", http.StatusFound)
			return
		}

		auth, ok := session.Values["authenticated"].(bool)
		if !ok || !auth {
			http.Redirect(w, r, "/login", http.StatusFound)
			return
		}

		start := time.Now()
		next.ServeHTTP(w, r)
		logger.Printf("[%s] %s from %s took %v",
			r.Method, r.RequestURI, r.RemoteAddr, time.Since(start))
	})
}

var (
	// 限速器映射表（可按接口或IP单独限速）
	limiters = make(map[string]*rate.Limiter)
	mu       sync.Mutex
)

// 每个key一个限速器
func getLimiter(key string) *rate.Limiter {
	mu.Lock()
	defer mu.Unlock()
	l, exists := limiters[key]
	if !exists {
		// 每秒允许 5 次请求，最大突发 10 次
		l = rate.NewLimiter(5, 10)
		limiters[key] = l
	}
	return l
}

// 限速中间件
func rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.RemoteAddr // 以 IP 作为限速单位
		limiter := getLimiter(key)

		if !limiter.Allow() {
			http.Error(w, "请求太频繁，请稍后重试", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	modules.LoadConfig()
	//modules.InitKafkaGroupCache() //redis
	//modules.InitSQLite()            //sqlite
	//modules.InitKafkaGroupCache()   //sqlite
	//modules.StartGroupWatcher()
	r := mux.NewRouter().StrictSlash(true)
	//r.Use(authMiddleware) // 应用中间件
	// 登录页面
	r.HandleFunc("/login", loginPage).Methods("GET")
	r.HandleFunc("/login", loginHandler).Methods("POST")
	// 登出
	r.HandleFunc("/logout", logoutHandler).Methods("GET")

	mime.AddExtensionType(".js", "application/javascript")
	mime.AddExtensionType(".vue", "application/javascript")
	mime.AddExtensionType(".css", "text/css")

	// 静态文件目录
	//fs := http.FileServer(http.Dir("./static"))
	//http.Handle("/", fs)
	//http.Handle("/static/", http.StripPrefix("/static/", fs))

    r.PathPrefix("/static/").Handler(http.StripPrefix("/static/", http.FileServer(http.Dir("static"))))
	// 创建一个需要登录的子路由
    protected := r.PathPrefix("/").Subrouter()
    protected.Use(authMiddleware)
    protected.Use(rateLimitMiddleware)    //限速中间件
	// 静态文件返回 Vue 前端
	r.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "templates/index.html")
	})
	// Kafka 查询接口
	protected.HandleFunc("/kafka_query", modules.HandleQuery).Methods("POST")
	//protected.HandleFunc("/async_query", modules.HandleAsyncQuery).Methods("POST")
	//protected.HandleFunc("/task_status/{task_id}", modules.HandleTaskStatus).Methods("GET")
	//protected.HandleFunc("/download/{task_id}", modules.HandleDownload).Methods("GET")
	protected.HandleFunc("/clusters", modules.HandleClusters).Methods("GET")
	protected.HandleFunc("/api/clusters", modules.ListClusters).Methods("GET")
	protected.HandleFunc("/api/topics", modules.GetTopics).Methods("GET")
	protected.HandleFunc("/api/groups", modules.GetGroups).Methods("GET")
	protected.HandleFunc("/api/group_detail", modules.GetGroupDetail).Methods("GET")

	fmt.Println("Server started at http://localhost:8085")
	//http.ListenAndServe(":8085", r)

	srv := &http.Server{
		Addr:    ":8085",
		Handler: r,
	}

	// 启动服务
	go func() {
		log.Println("server started at :8085")

		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen error: %v\n", err)
		}
	}()

	// 等待退出信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)

	<-quit
	log.Println("shutting down server...")

	// 给正在执行的请求 5 秒完成时间
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("server shutdown failed: %v\n", err)
	}

	log.Println("server exited properly")

}

// -------------------- 登录页面 --------------------
func loginPage(w http.ResponseWriter, r *http.Request) {
	tpl := `
<!DOCTYPE html>
<html>
<head><title>登录</title></head>
<body>
  <h1>Kafka 管理登录</h1>
  <form method="POST" action="/login">
    <label>用户名: <input type="text" name="username"></label><br>
    <label>密码: <input type="password" name="password"></label><br>
    <button type="submit">登录</button>
  </form>
</body>
</html>`
	t := template.Must(template.New("login").Parse(tpl))
	_ = t.Execute(w, nil)
}

func loginHandler(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	username := r.FormValue("username")
	password := r.FormValue("password")

	if checkCredentials(username, password) {
		session, _ := store.Get(r, "session-name")
		session.Values["authenticated"] = true
		session.Values["username"] = username
		session.Save(r, w)
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}

	http.Error(w, "用户名或密码错误", http.StatusUnauthorized)
}

func logoutHandler(w http.ResponseWriter, r *http.Request) {
	session, _ := store.Get(r, "session-name")
	session.Values["authenticated"] = false
	session.Save(r, w)
	http.Redirect(w, r, "/login", http.StatusFound)
}

// -------------------- 用户密码检查 --------------------
func checkCredentials(user, pass string) bool {
	validUser := os.Getenv("KAFKA_USER")
	if validUser == "" {
		validUser = "admin"
	}
	validPass := os.Getenv("KAFKA_PASS")
	if validPass == "" {
		validPass = "123456"
	}
	return user == validUser && pass == validPass
}

