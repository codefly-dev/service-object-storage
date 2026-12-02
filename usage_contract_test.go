package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"

	usagecontract "github.com/codefly-dev/core/contracts/usage"
	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	agentv1 "github.com/codefly-dev/core/generated/go/codefly/services/agent/v1"
)

// usageLibrary is the import path of the client library the contract names.
const usageLibrary = "github.com/codefly-dev/service-object-storage/libs/go"

func parsedUsageContract(t *testing.T) *usagecontract.Contract {
	t.Helper()
	contract, err := usagecontract.Parse([]byte(usageContract))
	if err != nil {
		t.Fatalf("usage.codefly.yaml is refused by its own reader: %v", err)
	}
	return contract
}

// The agent advertises its usage contract byte for byte, so a consumer's
// tooling reads exactly the file in this repository.
func TestTheAgentAdvertisesItsUsageContractVerbatim(t *testing.T) {
	parsedUsageContract(t)
	info, err := NewService().GetAgentInformation(context.Background(), &agentv1.AgentInformationRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetUsageContract() != usageContract || usageContract == "" {
		t.Fatalf("the advertised usage contract is not usage.codefly.yaml:\n%s", info.GetUsageContract())
	}
}

// A rule ID is permanent: an exception names it and a finding reports it.
// Adding a rule adds a line here; removing or renaming one is a decision.
func TestTheUsageRulesAreTheOnesPublished(t *testing.T) {
	want := []string{"OS-SDK-001", "OS-CONFIG-001", "OS-STORE-001", "OS-BINDER-001", "OS-MAINT-001", "OS-SESSION-001", "OS-PRESIGN-001", "OS-WATCH-001"}
	contract := parsedUsageContract(t)
	if len(contract.Rules) != len(want) {
		t.Fatalf("%d rules, want %d", len(contract.Rules), len(want))
	}
	for i, id := range want {
		if contract.Rules[i].ID != id {
			t.Errorf("rule %d is %s, want %s", i+1, contract.Rules[i].ID, id)
		}
		// A rule is introduced as a warning: a consumer pinning this release
		// has had no earlier one in which to hear about it.
		if contract.Rules[i].Severity != usagecontract.SeverityWarn {
			t.Errorf("%s is introduced as %s; a new rule starts as %s", id, contract.Rules[i].Severity, usagecontract.SeverityWarn)
		}
	}
}

// A rule that forbids calling one of this library's own functions names a
// function the library exports. A rename in libs/go without the contract
// would otherwise leave a rule that can never match.
func TestEveryForbiddenLibraryCallIsExported(t *testing.T) {
	checked := 0
	for _, rule := range parsedUsageContract(t).Rules {
		clause := rule.Detects("go")
		if clause == nil {
			continue
		}
		for _, symbol := range clause.ForbidCall {
			if !strings.HasPrefix(symbol, usageLibrary) {
				continue
			}
			at := strings.LastIndex(symbol, ".")
			directory := filepath.Join("libs", "go", filepath.FromSlash(strings.TrimPrefix(strings.TrimPrefix(symbol[:at], usageLibrary), "/")))
			if !exportsFunction(t, directory, symbol[at+1:]) {
				t.Errorf("%s forbids %s, and %s exports no such function", rule.ID, symbol, directory)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no rule forbids a call into the library; this test checks nothing")
	}
}

func exportsFunction(t *testing.T, directory, name string) bool {
	t.Helper()
	packages, err := parser.ParseDir(token.NewFileSet(), directory, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	for packageName, parsed := range packages {
		if strings.HasSuffix(packageName, "_test") {
			continue
		}
		for file, source := range parsed.Files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			for _, declaration := range source.Decls {
				if function, ok := declaration.(*ast.FuncDecl); ok && function.Recv == nil && function.Name.Name == name {
					return true
				}
			}
		}
	}
	return false
}

// usageFile is one consumer source file as a language plugin's semantic index
// projects it: what it imports and the calls it makes, as written.
type usageFile struct {
	path    string
	imports []string
	calls   []string
}

func consumerIndex(files ...usageFile) *basev1.SemanticIndex {
	index := &basev1.SemanticIndex{State: basev1.SemanticIndexState_SEMANTIC_INDEX_STATE_COMPLETE, Languages: []string{"go"}}
	for _, source := range files {
		index.Files = append(index.Files, &basev1.SemanticFile{Path: source.path, Language: "go", Imports: source.imports})
		symbol := &basev1.SemanticSymbol{Name: "f", Location: &basev1.SemanticLocation{Path: source.path}}
		for line, call := range source.calls {
			symbol.Calls = append(symbol.Calls, &basev1.SemanticUse{Name: call, Location: &basev1.SemanticLocation{Path: source.path, StartLine: int32(line + 1), StartColumn: 1}})
		}
		index.Symbols = append(index.Symbols, symbol)
	}
	return index
}

// Every rule with a detect clause is shown a consumer that breaks it and one
// that follows it, so a clause that stopped matching, or started matching
// correct use of the library, fails here.
func TestEveryDetectableRuleCatchesAViolationAndPassesTheLibrary(t *testing.T) {
	const stubs = "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
	contract := parsedUsageContract(t)
	cases := map[string]struct{ violating, complying usageFile }{
		"OS-SDK-001": {
			violating: usageFile{path: "store/open.go", imports: []string{"github.com/aws/aws-sdk-go-v2/service/s3"}, calls: []string{"s3.NewFromConfig"}},
			// The library's MinIO session issuer links the MinIO SDK itself; a
			// consumer that imports the issuer imports no SDK.
			complying: usageFile{path: "store/open.go", imports: []string{usageLibrary, usageLibrary + "/miniosession", stubs}, calls: []string{"storagev1.NewObjectStorageClient", "objectstorage.NewStore", "objectstorage.WithGatewaySessions", "store.Put", "store.PresignGet"}},
		},
		"OS-BINDER-001": {
			violating: usageFile{path: "cmd/server/main.go", imports: []string{usageLibrary, stubs}, calls: []string{"objectstorage.NewStore", "objectstorage.FixedBinder"}},
			complying: usageFile{path: "cmd/server/main.go", imports: []string{usageLibrary, stubs}, calls: []string{"objectstorage.NewStore", "objectstorage.BinderFunc", "objectstorage.NewMaintenance", "objectstorage.Own"}},
		},
	}
	for _, rule := range contract.Rules {
		if len(rule.Detect) == 0 {
			continue
		}
		c, covered := cases[rule.ID]
		if !covered {
			t.Errorf("%s has a detect clause and no violating and complying case here", rule.ID)
			continue
		}
		only := &usagecontract.Contract{Schema: contract.Schema, Summary: contract.Summary, Rules: []usagecontract.Rule{rule}}
		if findings := only.Detect(consumerIndex(c.violating)); len(findings) != 1 || findings[0].RuleID != rule.ID {
			t.Errorf("%s has findings %+v for its violation %+v, want one", rule.ID, findings, c.violating)
		}
		if findings := only.Detect(consumerIndex(c.complying)); len(findings) != 0 {
			t.Errorf("%s reports correct use of the library: %+v", rule.ID, findings)
		}
		// The same violation in a test is the library's own documented use (a
		// raw client proving the store's confinement, a fixed Binding), and is
		// excepted.
		inTest := c.violating
		inTest.path = strings.TrimSuffix(c.violating.path, ".go") + "_test.go"
		if findings := only.Detect(consumerIndex(inTest)); len(findings) != 0 {
			t.Errorf("%s reports a test file: %+v", rule.ID, findings)
		}
	}
	// OS-SDK-001 names every store's SDK, and a subpackage of one is the SDK.
	for _, imported := range []string{
		"github.com/aws/aws-sdk-go-v2/service/s3",
		"github.com/aws/aws-sdk-go-v2/feature/s3/manager",
		"github.com/aws/aws-sdk-go/service/s3",
		"cloud.google.com/go/storage",
		"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob",
		"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container",
		"github.com/minio/minio-go/v7",
		"github.com/minio/minio-go/v7/pkg/credentials",
		"gocloud.dev/blob",
		"gocloud.dev/blob/s3blob",
	} {
		findings := contract.Detect(consumerIndex(usageFile{path: "pkg/blobs.go", imports: []string{imported}}))
		if len(findings) != 1 || findings[0].RuleID != "OS-SDK-001" || findings[0].Kind != usagecontract.FindingImport {
			t.Errorf("a consumer importing %s has findings %+v, want one OS-SDK-001 import", imported, findings)
		}
	}
	// Whole contract, whole violating service: each detectable rule once.
	var all []usageFile
	for id, c := range cases {
		c.violating.path = "pkg/" + strings.ToLower(id) + ".go"
		all = append(all, c.violating)
	}
	if findings := contract.Detect(consumerIndex(all...)); len(findings) != len(cases) {
		t.Errorf("a service breaking every detectable rule has %d findings, want %d: %+v", len(findings), len(cases), findings)
	}
}
