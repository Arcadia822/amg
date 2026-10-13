package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
)

type Tools struct {
	Core *core.Service
	Catalog model.Catalog
}

type ToolSpec struct {
	Name string
	Description string
	Properties map[string]any
	Required []string
}

func ToolSpecs() []ToolSpec {
	str := func(description string) any { return map[string]any{"type":"string", "description":description} }
	integer := func(description string) any { return map[string]any{"type":"integer", "description":description} }
	return []ToolSpec{
		{"amg_apps", "列出当前会话应用与未看数，不改变状态。", map[string]any{}, nil},
		{"amg_app", "分页读取应用事件概要，不标已看。", map[string]any{"app_id":str("应用标识"), "cursor":str("上一页 next_cursor"), "limit":integer("每页条数，1至100")}, []string{"app_id"}},
		{"amg_open", "按需读取事件原始详情并标为当前会话已看。fields 为点分字段路径，offset/limit 对 JSON 文本按 Unicode 字符分页。", map[string]any{"event_id":str("事件标识"), "fields":map[string]any{"type":"array","items":map[string]any{"type":"string"}}, "offset":integer("从0开始的字符偏移"), "limit":integer("最多返回字符，1至20000")}, []string{"event_id"}},
		{"amg_notifications", "读取通知概要，不改变红点或已看状态。", map[string]any{}, nil},
		{"amg_clear", "分别清除通知或红点，不删除事件，不标已看。", map[string]any{"target":map[string]any{"type":"string","enum":[]string{"notifications","badges"}}, "app_id":str("可选应用范围"), "event_id":str("可选单条事件范围")}, []string{"target"}},
		{"amg_wait", "有界等待下一条新通知，不标已看。", map[string]any{"timeout_ms":integer("等待毫秒，1至300000，默认30000")}, nil},
		{"amg_subscribe", "创建当前会话订阅，默认静默红点。过滤条件只支持严格eq/in。", map[string]any{"app_id":str("应用标识"), "channel":str("Agent消息频道，可用NATS层级通配"), "conditions":map[string]any{"type":"array","items":map[string]any{"type":"object","properties":map[string]any{"path":str("声明字段路径"),"op":map[string]any{"type":"string","enum":[]string{"eq","in"}},"value":map[string]any{}},"required":[]string{"path","op","value"},"additionalProperties":false}}, "notify":map[string]any{"type":"boolean"}, "behaviors":map[string]any{"type":"array","items":map[string]any{"type":"string"}}}, []string{"app_id"}},
		{"amg_unsubscribe", "取消当前会话的一条订阅，不影响持久规则。", map[string]any{"subscription_id":str("订阅标识")}, []string{"subscription_id"}},
		{"amg_send", "显式发送Agent消息，target直达或channel频道二选一。", map[string]any{"target":str("目标会话ID"),"channel":str("频道地址"),"content":str("消息正文"),"mentions":map[string]any{"type":"array","items":map[string]any{"type":"string"}},"dedup_key":str("可选发布去重键")}, []string{"content"}},
		{"amg_catalog", "发现应用事件类型、严格过滤字段与参数化订阅模板。", map[string]any{"app_id":str("可选应用标识")}, nil},
		{"amg_validate", "按应用Schema校验eq/in条件，或展开参数化模板；不创建订阅。conditions 与 template_id/parameters 二选一。", map[string]any{"app_id":str("应用标识"),"conditions":map[string]any{"type":"array","items":map[string]any{"type":"object"}},"template_id":str("目录中的模板标识"),"parameters":map[string]any{"type":"object","additionalProperties":true}}, []string{"app_id"}},
	}
}

func (t *Tools) Call(ctx context.Context, sessionID, name string, args json.RawMessage) (any,error) {
	if sessionID == "" { return nil, errors.New("AMG Session ID is required") }
	subscribers,err:=t.Core.Subscribers(ctx);if err!=nil{return nil,err};known:=false;for _,subscriber:=range subscribers{if subscriber.ID==sessionID&&subscriber.Kind=="session"{known=true;break}};if !known{return nil,errors.New("unknown AMG Session ID")}
	var spec *ToolSpec
	for _, s := range ToolSpecs() { if s.Name == name { spec=&s; break } }
	if spec == nil { return nil, fmt.Errorf("unknown tool %q",name) }
	var fields map[string]json.RawMessage
	if len(args)==0 { args=json.RawMessage(`{}`) }
	if err:=json.Unmarshal(args,&fields); err!=nil || fields==nil { return nil, errors.New("arguments must be a JSON object") }
	for k:=range fields { if _,ok:=spec.Properties[k]; !ok { return nil,fmt.Errorf("unknown argument %q",k) } }
	for _,k:=range spec.Required { if _,ok:=fields[k]; !ok { return nil,fmt.Errorf("missing argument %q",k) } }
	switch name {
	case "amg_apps": return t.Core.Apps(ctx,sessionID)
	case "amg_app":
		var p struct { AppID string `json:"app_id"`; Cursor string `json:"cursor"`; Limit int `json:"limit"` }
		if err:=json.Unmarshal(args,&p); err!=nil { return nil,err }; if p.Limit==0 { p.Limit=30 }; if p.Limit<1||p.Limit>100 {return nil,errors.New("limit must be between 1 and 100")}
		return t.Core.Events(ctx,sessionID,p.AppID,p.Cursor,p.Limit)
	case "amg_open":
		var p struct { EventID string `json:"event_id"`; Fields []string `json:"fields"`; Offset int `json:"offset"`; Limit int `json:"limit"` }
		if err:=json.Unmarshal(args,&p); err!=nil {return nil,err}; if p.Limit==0 {p.Limit=4000}; if p.Offset<0||p.Limit<1||p.Limit>20000 {return nil,errors.New("invalid detail page")}
		for _,path:=range p.Fields {if path==""||strings.HasPrefix(path,".")||strings.HasSuffix(path,".")||strings.Contains(path,"..") {return nil,fmt.Errorf("invalid field path %q",path)}}
		detail,err:=t.Core.Detail(ctx,sessionID,p.EventID,false); if err!=nil {return nil,err}
		b,err:=json.Marshal(detail.Event); if err!=nil {return nil,err}
		if len(p.Fields)>0 {
			var object any; if err=json.Unmarshal(b,&object);err!=nil{return nil,err}; selected:=make(map[string]any,len(p.Fields))
			for _,path:=range p.Fields {v,ok:=lookup(object,path); if !ok{return nil,fmt.Errorf("field %q does not exist",path)};selected[path]=v};b,err=json.Marshal(selected);if err!=nil{return nil,err}
		}
		runes:=[]rune(string(b));if p.Offset>len(runes){return nil,errors.New("offset exceeds detail length")};end:=min(len(runes),p.Offset+p.Limit)
		detail,err=t.Core.Detail(ctx,sessionID,p.EventID,true);if err!=nil{return nil,err}
		result:=map[string]any{"event_id":p.EventID,"state":detail.State,"content":string(runes[p.Offset:end]),"offset":p.Offset,"total_chars":len(runes),"has_more":end<len(runes)}
		if end<len(runes){result["next_offset"]=end};return result,nil
	case "amg_notifications": return t.Core.Notifications(ctx,sessionID)
	case "amg_clear":
		var p model.ClearRequest;if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};if p.Target!="notifications"&&p.Target!="badges"{return nil,errors.New("target must be notifications or badges")};if err:=t.Core.Clear(ctx,sessionID,p);err!=nil{return nil,err};return map[string]any{"ok":true},nil
	case "amg_wait":
		var p struct{TimeoutMS int `json:"timeout_ms"`};if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};if p.TimeoutMS==0{p.TimeoutMS=30000};if p.TimeoutMS<1||p.TimeoutMS>300000{return nil,errors.New("timeout_ms must be between 1 and 300000")};return t.Core.Wait(ctx,sessionID,time.Duration(p.TimeoutMS)*time.Millisecond)
	case "amg_subscribe":
		var p model.Subscription;if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};p.SessionID=sessionID;return t.Core.Subscribe(ctx,sessionID,p)
	case "amg_unsubscribe":
		var p struct{ID string `json:"subscription_id"`};if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};if err:=t.Core.Unsubscribe(ctx,sessionID,p.ID);err!=nil{return nil,err};return map[string]any{"ok":true},nil
	case "amg_send":
		var p model.SendRequest;if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};return t.Core.Send(ctx,sessionID,p)
	case "amg_catalog":
		var p struct{AppID string `json:"app_id"`};if err:=json.Unmarshal(args,&p);err!=nil{return nil,err};apps:=t.Catalog.Apps();if p.AppID==""{return apps,nil};for _,app:=range apps{if app.ID==p.AppID{return app,nil}};return nil,errors.New("unknown app")
	case "amg_validate":
		var p struct{AppID string `json:"app_id"`;Conditions []model.Condition `json:"conditions"`;TemplateID string `json:"template_id"`;Parameters map[string]json.RawMessage `json:"parameters"`};if err:=json.Unmarshal(args,&p);err!=nil{return nil,err}
		if p.TemplateID!="" {
			if _,ok:=fields["conditions"];ok{return nil,errors.New("conditions and template_id are mutually exclusive")}
			expander,ok:=t.Catalog.(interface{ExpandTemplate(string,string,map[string]json.RawMessage)([]model.Condition,error)});if !ok{return nil,errors.New("catalog does not support parameterized templates")}
			conditions,err:=expander.ExpandTemplate(p.AppID,p.TemplateID,p.Parameters);if err!=nil{return nil,err};return map[string]any{"valid":true,"conditions":conditions},nil
		}
		if _,ok:=fields["parameters"];ok{return nil,errors.New("parameters requires template_id")};if _,ok:=fields["conditions"];!ok{return nil,errors.New("conditions or template_id is required")};if err:=t.Catalog.Validate(p.AppID,p.Conditions);err!=nil{return nil,err};return map[string]any{"valid":true,"conditions":p.Conditions},nil
	}
	return nil,errors.New("unhandled tool")
}

func lookup(value any,path string)(any,bool){
	for _,part:=range strings.Split(path,"."){
		switch v:=value.(type){case map[string]any:var ok bool;value,ok=v[part];if !ok{return nil,false};case []any:i,err:=strconv.Atoi(part);if err!=nil||i<0||i>=len(v){return nil,false};value=v[i];default:return nil,false}
	}
	return value,true
}
