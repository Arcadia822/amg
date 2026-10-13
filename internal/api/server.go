package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Server struct {
	Core *core.Service
	Plugins *plugin.Registry
	Tools *Tools
	OnSessionRegistered func(model.Subscriber)
	OnSessionEnded func(string)
	mux *http.ServeMux
}

func New(service *core.Service, registry *plugin.Registry) *Server {
	s:=&Server{Core:service,Plugins:registry,Tools:&Tools{Core:service,Catalog:registry},mux:http.NewServeMux()}
	s.routes()
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func reply(w http.ResponseWriter,value any,err error) {
	w.Header().Set("Content-Type","application/json")
	if err!=nil {w.WriteHeader(http.StatusBadRequest);_ = json.NewEncoder(w).Encode(map[string]any{"error":err.Error()});return}
	_ = json.NewEncoder(w).Encode(value)
}

func decode(w http.ResponseWriter,r *http.Request,v any) error {
	r.Body=http.MaxBytesReader(w,r.Body,8<<20)
	d:=json.NewDecoder(r.Body);d.DisallowUnknownFields()
	if err:=d.Decode(v);err!=nil{return err};var extra any
	if err:=d.Decode(&extra);err!=io.EOF {return errors.New("body must contain one JSON value")};return nil
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health",func(w http.ResponseWriter,r *http.Request){reply(w,map[string]any{"ok":true},nil)})
	s.mux.HandleFunc("GET /api/v1/tool-schemas",func(w http.ResponseWriter,r *http.Request){definitions:=make([]map[string]any,0);for _,spec:=range ToolSpecs(){schema:=map[string]any{"type":"object","properties":spec.Properties,"additionalProperties":false};if len(spec.Required)>0{schema["required"]=spec.Required};definitions=append(definitions,map[string]any{"name":spec.Name,"description":spec.Description,"inputSchema":schema})};reply(w,definitions,nil)})
	s.mux.HandleFunc("POST /webhook",func(w http.ResponseWriter,r *http.Request){
		body,err:=io.ReadAll(http.MaxBytesReader(w,r.Body,8<<20));if err!=nil{reply(w,nil,err);return};if !json.Valid(body){reply(w,nil,errors.New("webhook body must be JSON"));return}
		headers:=make(map[string]string,len(r.Header));for k:=range r.Header{headers[k]=r.Header.Get(k)}
		event,err:=s.Plugins.Recognize(r.Context(),headers,body);if err==nil{event,err=s.Core.Ingest(r.Context(),event)};reply(w,event,err)
	})
	s.mux.HandleFunc("POST /api/v1/events",func(w http.ResponseWriter,r *http.Request){var p model.Event;if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};v,err:=s.Core.Ingest(r.Context(),p);reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.Subscribers(r.Context());reply(w,v,err)})
	s.mux.HandleFunc("POST /api/v1/sessions",func(w http.ResponseWriter,r *http.Request){var p model.Subscriber;if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};v,err:=s.Core.RegisterSession(r.Context(),p);if err==nil&&s.OnSessionRegistered!=nil{s.OnSessionRegistered(v)};reply(w,v,err)})
	s.mux.HandleFunc("POST /api/v1/sessions/{id}/end",func(w http.ResponseWriter,r *http.Request){id:=r.PathValue("id");err:=s.Core.EndSession(r.Context(),id);if err==nil&&s.OnSessionEnded!=nil{s.OnSessionEnded(id)};reply(w,map[string]any{"ok":err==nil},err)})
	s.mux.HandleFunc("PUT /api/v1/agents/{id}",func(w http.ResponseWriter,r *http.Request){
		var p struct{Title string `json:"title"`;Settings model.AgentSettings `json:"settings"`};if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return}
		v:=model.Subscriber{ID:r.PathValue("id"),Kind:"agent",Title:p.Title,Harness:p.Settings.Harness,Workspace:p.Settings.Workspace};err:=s.Core.PutAgent(r.Context(),v,p.Settings);reply(w,v,err)
	})
	s.mux.HandleFunc("GET /api/v1/persistent-rules",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.Rules(r.Context(),r.URL.Query().Get("subscriber_id"));reply(w,v,err)})
	s.mux.HandleFunc("PUT /api/v1/persistent-rules/{id}",func(w http.ResponseWriter,r *http.Request){var p model.PersistentRule;if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};p.ID=r.PathValue("id");v,err:=s.Core.PutRule(r.Context(),p);reply(w,v,err)})
	s.mux.HandleFunc("POST /api/v1/persistent-rules",func(w http.ResponseWriter,r *http.Request){var p model.PersistentRule;if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};v,err:=s.Core.PutRule(r.Context(),p);reply(w,v,err)})
	s.mux.HandleFunc("DELETE /api/v1/persistent-rules/{id}",func(w http.ResponseWriter,r *http.Request){err:=s.Core.DeleteRule(r.Context(),r.PathValue("id"));reply(w,map[string]any{"ok":err==nil},err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/apps",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.Apps(r.Context(),r.PathValue("id"));reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/rules",func(w http.ResponseWriter,r *http.Request){
		id:=r.PathValue("id");rules,err:=s.Core.Rules(r.Context(),id);if err!=nil{reply(w,nil,err);return};subs,err:=s.Core.Subscriptions(r.Context(),id);reply(w,map[string]any{"persistent_rules":rules,"subscriptions":subs},err)
	})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/apps/{app}/events",func(w http.ResponseWriter,r *http.Request){limit:=30;if raw:=r.URL.Query().Get("limit");raw!=""{n,err:=strconv.Atoi(raw);if err!=nil||n<1||n>100{reply(w,nil,errors.New("invalid limit"));return};limit=n};v,err:=s.Core.Events(r.Context(),r.PathValue("id"),r.PathValue("app"),r.URL.Query().Get("cursor"),limit);reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/events/{event}",func(w http.ResponseWriter,r *http.Request){id:=r.PathValue("id");v,err:=s.Core.Detail(r.Context(),id,r.PathValue("event"),false);if err==nil{var results []model.BehaviorResult;results,err=s.Core.BehaviorResults(r.Context(),id);v.BehaviorResults=make([]model.BehaviorResult,0);for _,result:=range results{if result.EventID==r.PathValue("event"){v.BehaviorResults=append(v.BehaviorResults,result)}}};reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/notifications",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.Notifications(r.Context(),r.PathValue("id"));reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/triggers",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.Triggers(r.Context(),r.PathValue("id"));reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/behaviors",func(w http.ResponseWriter,r *http.Request){v,err:=s.Core.BehaviorResults(r.Context(),r.PathValue("id"));reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/apps",func(w http.ResponseWriter,r *http.Request){reply(w,s.Plugins.Apps(),nil)})
	s.mux.HandleFunc("GET /api/v1/plugins",func(w http.ResponseWriter,r *http.Request){reply(w,s.Plugins.Plugins(),nil)})
	s.mux.HandleFunc("POST /api/v1/plugins",func(w http.ResponseWriter,r *http.Request){var p struct{Path string `json:"path"`};if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};err:=s.Plugins.Install(r.Context(),p.Path);reply(w,map[string]any{"ok":err==nil},err)})
	s.mux.HandleFunc("PUT /api/v1/plugins/{id}/enabled",func(w http.ResponseWriter,r *http.Request){var p struct{Enabled bool `json:"enabled"`};if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};err:=s.Plugins.SetEnabled(r.Context(),r.PathValue("id"),p.Enabled);reply(w,map[string]any{"ok":err==nil},err)})
	s.mux.HandleFunc("DELETE /api/v1/plugins/{id}",func(w http.ResponseWriter,r *http.Request){err:=s.Plugins.Uninstall(r.Context(),r.PathValue("id"));reply(w,map[string]any{"ok":err==nil},err)})
	s.mux.HandleFunc("POST /api/v1/tools/{name}",func(w http.ResponseWriter,r *http.Request){var p json.RawMessage;if err:=decode(w,r,&p);err!=nil{reply(w,nil,err);return};v,err:=s.Tools.Call(r.Context(),r.Header.Get("X-AMG-Session-ID"),r.PathValue("name"),p);reply(w,v,err)})
	s.mux.HandleFunc("GET /api/v1/stream",func(w http.ResponseWriter,r *http.Request){
		flusher,ok:=w.(http.Flusher);if !ok{reply(w,nil,errors.New("streaming unavailable"));return};w.Header().Set("Content-Type","text/event-stream");w.Header().Set("Cache-Control","no-cache")
		ticker:=time.NewTicker(time.Second);defer ticker.Stop()
		for{if _,err:=fmt.Fprint(w,"data: {}\n\n");err!=nil{return};flusher.Flush();select{case <-r.Context().Done():return;case <-ticker.C:}}
	})
	server:=NewMCP(func(ctx context.Context,req *mcp.CallToolRequest,name string,args json.RawMessage)(any,error){id:="";if req.Extra!=nil{id=req.Extra.Header.Get("X-AMG-Session-ID")};return s.Tools.Call(ctx,id,name,args)})
	s.mux.Handle("/mcp",mcp.NewStreamableHTTPHandler(func(*http.Request)*mcp.Server{return server},&mcp.StreamableHTTPOptions{JSONResponse:true}))
}

func NewMCP(call func(context.Context,*mcp.CallToolRequest,string,json.RawMessage)(any,error))*mcp.Server{
	s:=mcp.NewServer(&mcp.Implementation{Name:"amg",Version:"0.1.0"},nil)
	for _,spec:=range ToolSpecs(){
		schema:=map[string]any{"type":"object","properties":spec.Properties,"additionalProperties":false};if len(spec.Required)>0{schema["required"]=spec.Required}
		s.AddTool(&mcp.Tool{Name:spec.Name,Description:spec.Description,InputSchema:schema},func(ctx context.Context,req *mcp.CallToolRequest)(*mcp.CallToolResult,error){
			value,err:=call(ctx,req,spec.Name,req.Params.Arguments);if err!=nil{return &mcp.CallToolResult{IsError:true,Content:[]mcp.Content{&mcp.TextContent{Text:err.Error()}}},nil};b,err:=json.Marshal(value);if err!=nil{return nil,err};return &mcp.CallToolResult{Content:[]mcp.Content{&mcp.TextContent{Text:string(b)}}},nil
		})
	}
	return s
}
