package interfaces

type TracingConfigCli struct {
	Provider string `yaml:"provider" default:"jaeger"`
	Option   Option `yaml:",inline"`
}

type TracingConfig struct {
	Jaeger Jaeger `yaml:"jaeger" json:"jaeger"`
}

type Jaeger struct {
	Url      string `yaml:"url" json:"url" desc:"tracing:jaeger:url" default:"127.0.0.1:6831"`
	Endpoint string `yaml:"endpoint" json:"endpoint" desc:"tracing:jaeger:endpoint"`
}

var TracingConfigManual = map[string]string{
	"tracing:jaeger:enable":   `enable jaeger tracing`,
	"tracing:jaeger:url":      `like 10.10.10.10:6831`,
	"tracing:jaeger:endpoint": `like http://10.10.10.10:14268/api/traces`,
}

func SetManual(man map[string]string) map[string]string {
	for k, v := range TracingConfigManual {
		man[k] = v
	}
	return man
}
