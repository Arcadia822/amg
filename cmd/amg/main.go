package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main(){if err:=run(os.Args[1:]);err!=nil{fmt.Fprintln(os.Stderr,err);os.Exit(1)}}

func run(args []string)error{
	if len(args)==0||args[0]=="help"||args[0]=="--help"{
		fmt.Println("AMG Agent Message Gateway\n\nCommands:\n  serve --data-dir PATH --listen 127.0.0.1:17890 --config FILE --web-dir PATH\n  tool NAME --session ID --json OBJECT [--url URL]\n  mcp --session ID [--url URL]\n  session register --json OBJECT | session end ID\n  agent set ID --json '{\"title\":\"...\",\"settings\":{...}}'\n  rule put ID --json OBJECT | rule delete ID\n  plugin install PATH | plugin enable ID | plugin disable ID | plugin uninstall ID\n\nAMG_URL and AMG_SESSION_ID supply connection defaults. Rules are configured in files/CLI and shown read-only in the UI.")
		return nil
	}
	if args[0]=="serve"{return serve(args[1:])}
	url:=os.Getenv("AMG_URL");if url==""{url="http://127.0.0.1:17890"}
	session:=os.Getenv("AMG_SESSION_ID")
	f:=flag.NewFlagSet(args[0],flag.ContinueOnError);f.SetOutput(os.Stderr)
	f.StringVar(&url,"url",url,"Gateway URL");f.StringVar(&session,"session",session,"Harness Session ID")
	raw:=f.String("json","{}","JSON arguments");file:=f.String("file","","Read JSON arguments from file")
	pos:=[]string{};rest:=args[1:]
	for len(rest)>0&&!strings.HasPrefix(rest[0],"-"){pos=append(pos,rest[0]);rest=rest[1:]}
	if err:=f.Parse(rest);err!=nil{return err};if len(f.Args())>0{return errors.New("unexpected arguments")}
	if *file!=""{b,err:=os.ReadFile(*file);if err!=nil{return err};*raw=string(b)}
	if !json.Valid([]byte(*raw)){return errors.New("--json/--file must contain valid JSON")}
	client:=&http.Client{Timeout:6*time.Minute}
	call:=func(method,path string,body []byte)([]byte,error){req,err:=http.NewRequest(method,strings.TrimRight(url,"/")+path,bytes.NewReader(body));if err!=nil{return nil,err};req.Header.Set("Content-Type","application/json");req.Header.Set("X-AMG-Session-ID",session);resp,err:=client.Do(req);if err!=nil{return nil,err};defer resp.Body.Close();b,err:=io.ReadAll(resp.Body);if err!=nil{return nil,err};if resp.StatusCode>=300{return nil,fmt.Errorf("HTTP %d: %s",resp.StatusCode,b)};return b,nil}
	var result []byte;var err error
	switch args[0]{
	case "tool":if len(pos)!=1{return errors.New("tool requires NAME")};result,err=call("POST","/api/v1/tools/"+pos[0],[]byte(*raw))
	case "mcp":
		if len(pos)!=0{return errors.New("mcp accepts only flags")};if session==""{return errors.New("mcp requires --session or AMG_SESSION_ID")}
		server:=api.NewMCP(func(ctx context.Context,req *mcp.CallToolRequest,name string,args json.RawMessage)(any,error){b,e:=call("POST","/api/v1/tools/"+name,args);if e!=nil{return nil,e};var value any;e=json.Unmarshal(b,&value);return value,e});return server.Run(context.Background(),&mcp.StdioTransport{})
	case "session":
		if len(pos)==1&&pos[0]=="register"{result,err=call("POST","/api/v1/sessions",[]byte(*raw))}else if len(pos)==2&&pos[0]=="end"{result,err=call("POST","/api/v1/sessions/"+pos[1]+"/end",[]byte(`{}`))}else{return errors.New("session register --json OBJECT or session end ID")}
	case "agent":if len(pos)!=2||pos[0]!="set"{return errors.New("agent set ID --json OBJECT")};result,err=call("PUT","/api/v1/agents/"+pos[1],[]byte(*raw))
	case "rule":
		if len(pos)!=2{return errors.New("rule put/delete ID")};switch pos[0]{case "put":result,err=call("PUT","/api/v1/persistent-rules/"+pos[1],[]byte(*raw));case "delete":result,err=call("DELETE","/api/v1/persistent-rules/"+pos[1],nil);default:return errors.New("unknown rule command")}
	case "plugin":
		if len(pos)!=2{return errors.New("plugin install/enable/disable/uninstall PATH_OR_ID")};switch pos[0]{case "install":b,_:=json.Marshal(map[string]string{"path":pos[1]});result,err=call("POST","/api/v1/plugins",b);case "enable","disable":b,_:=json.Marshal(map[string]bool{"enabled":pos[0]=="enable"});result,err=call("PUT","/api/v1/plugins/"+pos[1]+"/enabled",b);case "uninstall":result,err=call("DELETE","/api/v1/plugins/"+pos[1],nil);default:return errors.New("unknown plugin command")}
	default:return fmt.Errorf("unknown command %q",args[0])
	}
	if err!=nil{return err};fmt.Println(string(result));return nil
}

type configuration struct {
	Agents []struct{ID string `json:"id"`;Title string `json:"title"`;Settings model.AgentSettings `json:"settings"`} `json:"agents"`
	Rules []model.PersistentRule `json:"rules"`
	Plugins []string `json:"plugins"`
}

func loadConfig(ctx context.Context,path string,service *core.Service,registry *plugin.Registry)error{
	if path==""{return nil};b,err:=os.ReadFile(path);if err!=nil{return err};var cfg configuration
	d:=json.NewDecoder(bytes.NewReader(b));d.DisallowUnknownFields();if err=d.Decode(&cfg);err!=nil{return err};var extra any;if err=d.Decode(&extra);err!=io.EOF{return errors.New("configuration must contain one JSON object")}
	for _,p:=range cfg.Plugins{if !filepath.IsAbs(p){p=filepath.Join(filepath.Dir(path),p)};if err=registry.Install(ctx,p);err!=nil{return fmt.Errorf("plugin %s: %w",p,err)}}
	for _,a:=range cfg.Agents{if a.ID==""{return errors.New("agent id is required")};if err=service.PutAgent(ctx,model.Subscriber{ID:a.ID,Kind:"agent",Title:a.Title},a.Settings);err!=nil{return fmt.Errorf("agent %s: %w",a.ID,err)}}
	for _,r:=range cfg.Rules{if r.ID==""{return errors.New("configured rule id is required")};if _,err=service.PutRule(ctx,r);err!=nil{return fmt.Errorf("rule %s: %w",r.ID,err)}}
	return nil
}

func serve(args []string)error{
	f:=flag.NewFlagSet("serve",flag.ContinueOnError)
	data:=f.String("data-dir",".amg/data","Persistent gateway state directory")
	listen:=f.String("listen","127.0.0.1:17890","HTTP listen address")
	retention:=f.Duration("retention",30*24*time.Hour,"Finite event retention duration")
	config:=f.String("config","","JSON App/agent/persistent-rule configuration file")
	web:=f.String("web-dir","web","Shared UI assets directory")
	extension:=f.String("extension","extensions/omp/index.ts","OMP extension path")
	if err:=f.Parse(args);err!=nil{return err};if f.NArg()!=0{return errors.New("unexpected serve arguments")};if *retention<=0{return errors.New("retention must be positive")}
	ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM);defer stop()
	listener,err:=net.Listen("tcp",*listen);if err!=nil{return err};defer listener.Close()
	host,port,err:=net.SplitHostPort(listener.Addr().String());if err!=nil{return err};if host==""||host=="0.0.0.0"||host=="::"{host="127.0.0.1"};gatewayURL:="http://"+net.JoinHostPort(host,port)
	registry,err:=plugin.New(ctx,plugin.Options{DataDir:*data});if err!=nil{return err};defer registry.Close()
	extPath,err:=filepath.Abs(*extension);if err!=nil{return err}
	manager,err:=harness.New(harness.Options{GatewayURL:gatewayURL,ExtensionPath:extPath,SessionDir:filepath.Join(*data,"sessions")});if err!=nil{return err}
	service,err:=core.New(ctx,core.Options{DataDir:*data,Retention:*retention,Catalog:registry,Launcher:manager});if err!=nil{manager.Close();return err};defer service.Close();defer manager.Close()
	if err=loadConfig(ctx,*config,service,registry);err!=nil{return err}
	server:=api.New(service,registry)
	server.OnSessionRegistered=manager.OnSessionRegistered
	server.OnSessionEnded=manager.OnSessionEnded
	mux:=http.NewServeMux();mux.Handle("/api/",server.Handler());mux.Handle("/webhook",server.Handler());mux.Handle("/health",server.Handler());mux.Handle("/mcp",server.Handler());mux.Handle("/",http.FileServer(http.Dir(*web)))
	httpServer:=&http.Server{Handler:mux,ReadHeaderTimeout:10*time.Second}
	errCh:=make(chan error,1);go func(){errCh<-httpServer.Serve(listener)}()
	fmt.Fprintf(os.Stderr,"AMG listening %s\n",gatewayURL)
	select{case <-ctx.Done():shutdownCtx,cancel:=context.WithTimeout(context.Background(),10*time.Second);defer cancel();return httpServer.Shutdown(shutdownCtx);case err=<-errCh:if errors.Is(err,http.ErrServerClosed){return nil};return err}
}
