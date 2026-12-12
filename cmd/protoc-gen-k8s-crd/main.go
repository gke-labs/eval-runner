// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

const (
	markerRoot      = "+kubebuilder:object:root=true"
	markerOptional  = "+optional"
	prefixCRDMarker = "+k8s:crd:"
)

type pluginConfig struct {
	packageName   string
	externalTypes map[string]string
}

func main() {
	var descriptorSetPath string
	var targetFile string
	var outputDirectory string
	var pluginOptions string

	// Uses --descriptor-set instead of protoc --plugin because ap's protoc wrapper rejects unregistered --<name>_out plugins.
	flag.StringVar(&descriptorSetPath, "descriptor-set", "", "Path to a FileDescriptorSet binary produced by protoc -o")
	flag.StringVar(&targetFile, "file", "", "Proto file path within the descriptor set to generate")
	flag.StringVar(&outputDirectory, "out", ".", "Output directory for generated Go files")
	flag.StringVar(&pluginOptions, "opt", "", "Comma-separated plugin options")
	flag.Parse()

	if descriptorSetPath == "" {
		fmt.Fprintln(os.Stderr, "protoc-gen-k8s-crd: --descriptor-set is required")
		os.Exit(1)
	}
	if err := runFromDescriptorSet(descriptorSetPath, targetFile, outputDirectory, pluginOptions); err != nil {
		fmt.Fprintf(os.Stderr, "protoc-gen-k8s-crd: %v", err)
		fmt.Fprintln(os.Stderr)
		os.Exit(1)
	}
}

func newProtogenOptions() (protogen.Options, *pluginConfig) {
	config := &pluginConfig{
		externalTypes: make(map[string]string),
	}
	options := protogen.Options{
		ParamFunc: func(name, value string) error {
			switch name {
			case "package":
				config.packageName = value
				return nil
			case "external_type":
				parts := strings.SplitN(value, "=", 2)
				if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
					return fmt.Errorf("invalid external_type %q: expected <proto.FullName>=<GoType>", value)
				}
				config.externalTypes[parts[0]] = parts[1]
				return nil
			case "paths":
				return nil
			default:
				return fmt.Errorf("unknown parameter %q", name)
			}
		},
	}
	return options, config
}

func runFromDescriptorSet(descriptorSetPath, targetFile, outputDirectory, pluginOptions string) error {
	descriptorBytes, err := os.ReadFile(descriptorSetPath)
	if err != nil {
		return fmt.Errorf("reading descriptor set %s: %w", descriptorSetPath, err)
	}
	var descriptorSet descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(descriptorBytes, &descriptorSet); err != nil {
		return fmt.Errorf("unmarshaling descriptor set %s: %w", descriptorSetPath, err)
	}

	var filesToGenerate []string
	if targetFile != "" {
		filesToGenerate = []string{targetFile}
	} else {
		for _, file := range descriptorSet.File {
			filesToGenerate = append(filesToGenerate, file.GetName())
		}
	}

	request := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: filesToGenerate,
		ProtoFile:      descriptorSet.File,
	}
	if pluginOptions != "" {
		request.Parameter = &pluginOptions
	}

	options, config := newProtogenOptions()
	plugin, err := options.New(request)
	if err != nil {
		return fmt.Errorf("initializing protogen plugin: %w", err)
	}
	plugin.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
	for _, file := range plugin.Files {
		if !file.Generate {
			continue
		}
		if err := generateFile(plugin, file, config); err != nil {
			return err
		}
	}

	response := plugin.Response()
	if response.GetError() != "" {
		return fmt.Errorf("code generation failed: %s", response.GetError())
	}

	for _, file := range response.File {
		outputPath := filepath.Join(outputDirectory, file.GetName())
		if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
			return fmt.Errorf("creating output directory for %s: %w", outputPath, err)
		}
		if err := os.WriteFile(outputPath, []byte(file.GetContent()), 0o644); err != nil {
			return fmt.Errorf("writing %s: %w", outputPath, err)
		}
	}
	return nil
}

type messageKind int

const (
	messageKindRegular messageKind = iota
	messageKindObjectRoot
	messageKindListRoot
)

func linef(buffer *bytes.Buffer, formatString string, args ...any) {
	fmt.Fprintf(buffer, formatString, args...)
	fmt.Fprintln(buffer)
}

func classifyRootMessage(message *protogen.Message) messageKind {
	if !hasCommentMarker(message.Comments.Leading, markerRoot) {
		return messageKindRegular
	}
	for _, field := range message.Fields {
		if field.Desc.Name() == "metadata" && field.Message != nil {
			switch field.Message.Desc.Name() {
			case "ObjectMeta":
				return messageKindObjectRoot
			case "ListMeta":
				return messageKindListRoot
			}
		}
	}
	return messageKindRegular
}

func isBuiltinSkippedMessage(message *protogen.Message, config *pluginConfig) bool {
	fullName := string(message.Desc.FullName())
	if _, ok := config.externalTypes[fullName]; ok {
		return true
	}
	if fullName == "google.protobuf.Timestamp" {
		return true
	}
	switch message.Desc.Name() {
	case "ObjectMeta", "OwnerReference", "ListMeta", "Condition":
		return true
	}
	return false
}

func collectReachable(file *protogen.File, config *pluginConfig) (map[*protogen.Message]bool, map[*protogen.Enum]bool, []*protogen.Message) {
	reachableMessages := make(map[*protogen.Message]bool)
	reachableEnums := make(map[*protogen.Enum]bool)
	var roots []*protogen.Message

	var visitMessage func(message *protogen.Message)
	visitMessage = func(message *protogen.Message) {
		if message == nil || reachableMessages[message] {
			return
		}
		if isBuiltinSkippedMessage(message, config) {
			return
		}
		reachableMessages[message] = true
		for _, field := range message.Fields {
			if field.Desc.IsMap() {
				if field.Message != nil && len(field.Message.Fields) == 2 {
					valueField := field.Message.Fields[1]
					if valueField.Message != nil {
						visitMessage(valueField.Message)
					}
					if valueField.Enum != nil {
						reachableEnums[valueField.Enum] = true
					}
				}
				continue
			}
			if field.Enum != nil {
				reachableEnums[field.Enum] = true
			}
			if field.Message != nil {
				visitMessage(field.Message)
			}
		}
	}

	for _, message := range file.Messages {
		if classifyRootMessage(message) != messageKindRegular {
			roots = append(roots, message)
			visitMessage(message)
		}
	}

	return reachableMessages, reachableEnums, roots
}

func generateFile(plugin *protogen.Plugin, file *protogen.File, config *pluginConfig) error {
	reachableMessages, reachableEnums, roots := collectReachable(file, config)
	if len(roots) == 0 {
		return nil
	}

	packageName := config.packageName
	if packageName == "" {
		packageName = string(file.GoPackageName)
	}

	baseName := strings.TrimSuffix(filepath.Base(file.Desc.Path()), ".proto")
	outputName := baseName + "_crd.pb.go"

	var buffer bytes.Buffer
	writeHeader(&buffer, file.Desc.Path(), packageName)

	var orderedEnums []*protogen.Enum
	for _, enum := range file.Enums {
		if reachableEnums[enum] {
			orderedEnums = append(orderedEnums, enum)
		}
	}
	var orderedMessages []*protogen.Message
	for _, message := range file.Messages {
		if reachableMessages[message] {
			orderedMessages = append(orderedMessages, message)
		}
	}

	for _, enum := range orderedEnums {
		writeEnum(&buffer, enum)
	}
	for _, message := range orderedMessages {
		if err := writeMessage(&buffer, message, config); err != nil {
			return err
		}
	}
	for _, message := range orderedMessages {
		if err := writeDeepCopy(&buffer, message, config); err != nil {
			return err
		}
	}

	fmt.Fprintln(&buffer, "func init() {")
	var registeredTypes []string
	for _, root := range roots {
		registeredTypes = append(registeredTypes, "&"+root.GoIdent.GoName+"{}")
	}
	linef(&buffer, "SchemeBuilder.Register(%s)", strings.Join(registeredTypes, ", "))
	fmt.Fprintln(&buffer, "}")

	formatted, err := format.Source(buffer.Bytes())
	if err != nil {
		return fmt.Errorf("formatting generated CRD file %s: %w", outputName, err)
	}

	generatedFile := plugin.NewGeneratedFile(outputName, "")
	if _, err := generatedFile.Write(formatted); err != nil {
		return fmt.Errorf("writing generated CRD file %s: %w", outputName, err)
	}
	return nil
}

func writeHeader(buffer *bytes.Buffer, sourcePath, packageName string) {
	buffer.WriteString(`// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

`)
	fmt.Fprintln(buffer, "// Code generated by protoc-gen-k8s-crd. DO NOT EDIT.")
	linef(buffer, "// source: %s", sourcePath)
	fmt.Fprintln(buffer)
	linef(buffer, "package %s", packageName)
	fmt.Fprintln(buffer)
	fmt.Fprintln(buffer, "import (")
	fmt.Fprintln(buffer, `metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"`)
	fmt.Fprintln(buffer, `"k8s.io/apimachinery/pkg/runtime"`)
	fmt.Fprintln(buffer, ")")
	fmt.Fprintln(buffer)
}

func writeEnum(buffer *bytes.Buffer, enum *protogen.Enum) {
	enumName := enum.GoIdent.GoName
	writeFilteredComments(buffer, enum.Comments.Leading)
	linef(buffer, "type %s string", enumName)
	fmt.Fprintln(buffer)

	prefix := upperSnake(enumName) + "_"
	fmt.Fprintln(buffer, "const (")
	for _, value := range enum.Values {
		rawName := string(value.Desc.Name())
		suffix := strings.TrimPrefix(rawName, prefix)
		if suffix == "UNSPECIFIED" || (value.Desc.Number() == 0 && strings.HasSuffix(rawName, "_UNSPECIFIED")) {
			continue
		}
		pascalSuffix := snakeToPascal(suffix)
		constantName := enumName + pascalSuffix
		wireValue := pascalSuffix
		if customValue, ok := commentDirective(value.Comments.Leading, "value"); ok {
			wireValue = customValue
		}
		writeFilteredComments(buffer, value.Comments.Leading)
		linef(buffer, "%s %s = %q", constantName, enumName, wireValue)
		fmt.Fprintln(buffer)
	}
	fmt.Fprintln(buffer, ")")
	fmt.Fprintln(buffer)
}

func writeMessage(buffer *bytes.Buffer, message *protogen.Message, config *pluginConfig) error {
	kind := classifyRootMessage(message)
	typeName := message.GoIdent.GoName

	writeFilteredComments(buffer, message.Comments.Leading)
	// DeepCopy methods are generated directly by this plugin; disable controller-gen object generation for this type.
	fmt.Fprintln(buffer, "// +kubebuilder:object:generate=false")
	linef(buffer, "type %s struct {", typeName)

	if kind == messageKindObjectRoot {
		fmt.Fprintln(buffer, `metav1.TypeMeta `+"`"+`json:",inline"`+"`")
		fmt.Fprintln(buffer, `metav1.ObjectMeta `+"`"+`json:"metadata,omitempty"`+"`")
		fmt.Fprintln(buffer)
	} else if kind == messageKindListRoot {
		fmt.Fprintln(buffer, `metav1.TypeMeta `+"`"+`json:",inline"`+"`")
		fmt.Fprintln(buffer, `metav1.ListMeta `+"`"+`json:"metadata,omitempty"`+"`")
	}

	for _, field := range message.Fields {
		if kind != messageKindRegular && field.Desc.Name() == "metadata" {
			continue
		}
		if err := validateField(field); err != nil {
			return err
		}
		if err := writeField(buffer, field, kind, config); err != nil {
			return err
		}
	}
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)
	return nil
}

func validateField(field *protogen.Field) error {
	if field.Oneof != nil && !field.Oneof.Desc.IsSynthetic() {
		return fmt.Errorf("field %s: oneof fields are not supported in CRD messages", field.Desc.FullName())
	}
	if field.Desc.IsList() && field.Desc.Kind() == protoreflect.BytesKind {
		return fmt.Errorf("field %s: repeated bytes fields are not supported in CRD messages", field.Desc.FullName())
	}
	if field.Desc.IsMap() && field.Message != nil && len(field.Message.Fields) == 2 && field.Message.Fields[1].Desc.Kind() == protoreflect.BytesKind {
		return fmt.Errorf("field %s: map values of type bytes are not supported in CRD messages", field.Desc.FullName())
	}
	return nil
}

func writeField(buffer *bytes.Buffer, field *protogen.Field, parentKind messageKind, config *pluginConfig) error {
	writeFilteredComments(buffer, field.Comments.Leading)
	goName := snakeToPascal(string(field.Desc.Name()))
	goType, err := fieldGoType(field, parentKind, config)
	if err != nil {
		return err
	}
	jsonName := field.Desc.JSONName()
	omitempty := hasCommentMarker(field.Comments.Leading, markerOptional)
	if parentKind == messageKindObjectRoot && (field.Desc.Name() == "spec" || field.Desc.Name() == "status") {
		omitempty = true
	}
	if parentKind == messageKindListRoot && field.Desc.Name() == "items" {
		omitempty = false
	}
	tag := jsonName
	if omitempty {
		tag += ",omitempty"
	}
	linef(buffer, "%s %s `json:%q`", goName, goType, tag)
	return nil
}

func fieldGoType(field *protogen.Field, parentKind messageKind, config *pluginConfig) (string, error) {
	if field.Desc.IsMap() {
		keyType, err := scalarGoType(field.Message.Fields[0].Desc.Kind())
		if err != nil {
			return "", fmt.Errorf("field %s map key: %w", field.Desc.FullName(), err)
		}
		valueField := field.Message.Fields[1]
		valueType, err := singularGoType(valueField, config)
		if err != nil {
			return "", fmt.Errorf("field %s map value: %w", field.Desc.FullName(), err)
		}
		return fmt.Sprintf("map[%s]%s", keyType, valueType), nil
	}

	if field.Desc.IsList() {
		elementType, err := singularGoType(field, config)
		if err != nil {
			return "", err
		}
		return "[]" + elementType, nil
	}

	if field.Message != nil {
		fullName := string(field.Message.Desc.FullName())
		if fullName == "google.protobuf.Timestamp" {
			if customType, ok := commentDirective(field.Comments.Leading, "type"); ok {
				return "*" + customType, nil
			}
			return "*metav1.Time", nil
		}
		baseType := messageGoType(field.Message, config)
		if parentKind == messageKindObjectRoot && (field.Desc.Name() == "spec" || field.Desc.Name() == "status") {
			return baseType, nil
		}
		if hasCommentMarker(field.Comments.Leading, markerOptional) {
			return "*" + baseType, nil
		}
		return baseType, nil
	}

	baseType, err := singularGoType(field, config)
	if err != nil {
		return "", err
	}
	if field.Desc.HasOptionalKeyword() {
		return "*" + baseType, nil
	}
	return baseType, nil
}

func singularGoType(field *protogen.Field, config *pluginConfig) (string, error) {
	if field.Message != nil {
		fullName := string(field.Message.Desc.FullName())
		if fullName == "google.protobuf.Timestamp" {
			if customType, ok := commentDirective(field.Comments.Leading, "type"); ok {
				return customType, nil
			}
			return "metav1.Time", nil
		}
		return messageGoType(field.Message, config), nil
	}
	if field.Enum != nil {
		return field.Enum.GoIdent.GoName, nil
	}
	goType, err := scalarGoType(field.Desc.Kind())
	if err != nil {
		return "", fmt.Errorf("field %s: %w", field.Desc.FullName(), err)
	}
	return goType, nil
}

func messageGoType(message *protogen.Message, config *pluginConfig) string {
	fullName := string(message.Desc.FullName())
	if externalType, ok := config.externalTypes[fullName]; ok {
		return externalType
	}
	if message.Desc.Name() == "Condition" {
		return "metav1.Condition"
	}
	return message.GoIdent.GoName
}

func scalarGoType(kind protoreflect.Kind) (string, error) {
	switch kind {
	case protoreflect.BoolKind:
		return "bool", nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return "int32", nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return "int64", nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return "uint32", nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return "uint64", nil
	case protoreflect.FloatKind:
		return "float32", nil
	case protoreflect.DoubleKind:
		return "float64", nil
	case protoreflect.StringKind:
		return "string", nil
	case protoreflect.BytesKind:
		return "[]byte", nil
	default:
		return "", fmt.Errorf("unsupported protobuf field kind %v", kind)
	}
}

func writeDeepCopy(buffer *bytes.Buffer, message *protogen.Message, config *pluginConfig) error {
	kind := classifyRootMessage(message)
	typeName := message.GoIdent.GoName

	fmt.Fprintln(buffer, "// DeepCopyInto copies the receiver, writing into out. in must be non-nil.")
	linef(buffer, "func (in *%s) DeepCopyInto(out *%s) {", typeName, typeName)
	fmt.Fprintln(buffer, "*out = *in")

	if kind == messageKindObjectRoot {
		fmt.Fprintln(buffer, "out.TypeMeta = in.TypeMeta")
		fmt.Fprintln(buffer, "in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)")
	} else if kind == messageKindListRoot {
		fmt.Fprintln(buffer, "out.TypeMeta = in.TypeMeta")
		fmt.Fprintln(buffer, "in.ListMeta.DeepCopyInto(&out.ListMeta)")
	}

	for _, field := range message.Fields {
		if kind != messageKindRegular && field.Desc.Name() == "metadata" {
			continue
		}
		if err := writeFieldDeepCopy(buffer, field, kind, config); err != nil {
			return err
		}
	}
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)

	linef(buffer, "// DeepCopy copies the receiver, creating a new %s.", typeName)
	linef(buffer, "func (in *%s) DeepCopy() *%s {", typeName, typeName)
	fmt.Fprintln(buffer, "if in == nil {")
	fmt.Fprintln(buffer, "return nil")
	fmt.Fprintln(buffer, "}")
	linef(buffer, "out := new(%s)", typeName)
	fmt.Fprintln(buffer, "in.DeepCopyInto(out)")
	fmt.Fprintln(buffer, "return out")
	fmt.Fprintln(buffer, "}")
	fmt.Fprintln(buffer)

	if kind == messageKindObjectRoot || kind == messageKindListRoot {
		fmt.Fprintln(buffer, "// DeepCopyObject copies the receiver, creating a new runtime.Object.")
		linef(buffer, "func (in *%s) DeepCopyObject() runtime.Object {", typeName)
		fmt.Fprintln(buffer, "if c := in.DeepCopy(); c != nil {")
		fmt.Fprintln(buffer, "return c")
		fmt.Fprintln(buffer, "}")
		fmt.Fprintln(buffer, "return nil")
		fmt.Fprintln(buffer, "}")
		fmt.Fprintln(buffer)
	}
	return nil
}

func writeFieldDeepCopy(buffer *bytes.Buffer, field *protogen.Field, parentKind messageKind, config *pluginConfig) error {
	goName := snakeToPascal(string(field.Desc.Name()))

	if field.Desc.IsMap() {
		goType, err := fieldGoType(field, parentKind, config)
		if err != nil {
			return err
		}
		valueField := field.Message.Fields[1]
		linef(buffer, "if in.%s != nil {", goName)
		linef(buffer, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buffer, "*out = make(%s, len(*in))", goType)
		fmt.Fprintln(buffer, "for key, value := range *in {")
		if valueField.Message != nil {
			valueType, err := singularGoType(valueField, config)
			if err != nil {
				return err
			}
			linef(buffer, "var copiedValue %s", valueType)
			fmt.Fprintln(buffer, "value.DeepCopyInto(&copiedValue)")
			fmt.Fprintln(buffer, "(*out)[key] = copiedValue")
		} else {
			fmt.Fprintln(buffer, "(*out)[key] = value")
		}
		fmt.Fprintln(buffer, "}")
		fmt.Fprintln(buffer, "}")
		return nil
	}

	if field.Desc.IsList() {
		elementType, err := singularGoType(field, config)
		if err != nil {
			return err
		}
		linef(buffer, "if in.%s != nil {", goName)
		linef(buffer, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buffer, "*out = make([]%s, len(*in))", elementType)
		if field.Message != nil {
			fmt.Fprintln(buffer, "for i := range *in {")
			fmt.Fprintln(buffer, "(*in)[i].DeepCopyInto(&(*out)[i])")
			fmt.Fprintln(buffer, "}")
		} else {
			fmt.Fprintln(buffer, "copy(*out, *in)")
		}
		fmt.Fprintln(buffer, "}")
		return nil
	}

	if field.Message != nil {
		goType, err := fieldGoType(field, parentKind, config)
		if err != nil {
			return err
		}
		if strings.HasPrefix(goType, "*") {
			elementType := strings.TrimPrefix(goType, "*")
			linef(buffer, "if in.%s != nil {", goName)
			linef(buffer, "in, out := &in.%s, &out.%s", goName, goName)
			linef(buffer, "*out = new(%s)", elementType)
			fmt.Fprintln(buffer, "(*in).DeepCopyInto(*out)")
			fmt.Fprintln(buffer, "}")
		} else {
			linef(buffer, "in.%s.DeepCopyInto(&out.%s)", goName, goName)
		}
		return nil
	}

	if field.Desc.Kind() == protoreflect.BytesKind {
		linef(buffer, "if in.%s != nil {", goName)
		linef(buffer, "in, out := &in.%s, &out.%s", goName, goName)
		fmt.Fprintln(buffer, "*out = make([]byte, len(*in))")
		fmt.Fprintln(buffer, "copy(*out, *in)")
		fmt.Fprintln(buffer, "}")
		return nil
	}

	if field.Desc.HasOptionalKeyword() {
		elementType, err := singularGoType(field, config)
		if err != nil {
			return err
		}
		linef(buffer, "if in.%s != nil {", goName)
		linef(buffer, "in, out := &in.%s, &out.%s", goName, goName)
		linef(buffer, "*out = new(%s)", elementType)
		fmt.Fprintln(buffer, "**out = **in")
		fmt.Fprintln(buffer, "}")
	}
	return nil
}

func commentLines(comments protogen.Comments) []string {
	var lines []string
	scanner := bufio.NewScanner(strings.NewReader(string(comments)))
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines
}

func hasCommentMarker(comments protogen.Comments, marker string) bool {
	for _, line := range commentLines(comments) {
		if strings.TrimSpace(line) == marker {
			return true
		}
	}
	return false
}

func commentDirective(comments protogen.Comments, key string) (string, bool) {
	prefix := prefixCRDMarker + key + "="
	for _, line := range commentLines(comments) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, prefix) {
			return strings.TrimPrefix(trimmed, prefix), true
		}
	}
	return "", false
}

func writeFilteredComments(buffer *bytes.Buffer, comments protogen.Comments) {
	for _, line := range commentLines(comments) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, prefixCRDMarker) {
			continue
		}
		if trimmed == "" {
			fmt.Fprintln(buffer, "//")
		} else {
			linef(buffer, "// %s", trimmed)
		}
	}
}

func upperSnake(pascal string) string {
	var builder strings.Builder
	runes := []rune(pascal)
	for index, character := range runes {
		if index > 0 && unicode.IsUpper(character) && (unicode.IsLower(runes[index-1]) || (index+1 < len(runes) && unicode.IsLower(runes[index+1]))) {
			builder.WriteByte('_')
		}
		builder.WriteRune(unicode.ToUpper(character))
	}
	return builder.String()
}

func snakeToPascal(snake string) string {
	parts := strings.Split(snake, "_")
	var builder strings.Builder
	for _, part := range parts {
		if part == "" {
			continue
		}
		lower := strings.ToLower(part)
		if lower == "id" {
			builder.WriteString("ID")
			continue
		}
		runes := []rune(lower)
		runes[0] = unicode.ToUpper(runes[0])
		builder.WriteString(string(runes))
	}
	return builder.String()
}
