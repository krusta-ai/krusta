# Tour do código da Fase 0 (conceitos de Rust pelo caminho)

Este guia percorre o que existe no repositório e explica cada conceito de Rust no ponto em
que ele aparece. Leia com o código aberto ao lado.

## 1. Workspace e crates

`Cargo.toml` na raiz é um **workspace**: vários pacotes (**crates**) que compilam juntos,
com um único `Cargo.lock` e uma única pasta `target/`.

- `[workspace.package]` e `[workspace.dependencies]` definem versão, licença, MSRV e
  versões de dependências uma vez só. Cada crate herda com `version.workspace = true`.
- `[workspace.lints]` liga os mesmos lints do compilador e do **clippy** (o linter oficial)
  em todos os crates. Ex.: `unwrap_used = "deny"` faz o build de lint falhar se alguém usar
  `.unwrap()` fora de testes.
- **MSRV** (`rust-version = "1.89"`) é a versão mínima do Rust que prometemos suportar.
- **Edition 2024** é a "versão da linguagem" usada; editions mudam detalhes de sintaxe
  sem quebrar crates antigos.

Os crates hoje:

| Crate | Papel |
|---|---|
| `krusta` | Fachada: o único que o usuário importa. Só reexporta (`pub use`). |
| `krusta-core` | Contratos: tipos, erros, traits de conectores, backends em memória. |
| `krusta-testkit` | Suítes de conformidade que todo backend precisa passar. |
| `xtask` | Automação do repositório, escrita em Rust (`cargo xtask quality`). |

**Features do Cargo** (`[features]` em `krusta-core/Cargo.toml`) são partes opcionais do
crate. `memory` liga os backends em memória. É assim que o núcleo vai compilar sem
Postgres ou SDKs de nuvem: cada backend vira uma feature.

## 2. Newtypes e "parse, don't validate" (`id.rs`)

```rust
pub struct ThreadId(String);
```

Um **newtype** é uma struct com um único campo. O campo é privado, então ninguém cria um
`ThreadId` diretamente: só por `ThreadId::try_from("t_1")`, que valida. Resultado:

- Se uma função recebe `ThreadId`, ela sabe que o valor é válido. Não precisa checar de novo.
- O compilador impede passar um `RunId` onde se espera um `ThreadId`, mesmo sendo os dois
  "só uma string" por dentro.

`TryFrom` é o **trait** padrão para conversões que podem falhar. Ele devolve `Result`.

`#[serde(try_from = "String")]` faz o Serde (biblioteca de JSON) passar pela mesma
validação ao ler JSON. Não existe porta dos fundos.

**`macro_rules!`**: são 8 tipos de id com o mesmo código. Em vez de copiar e colar, o macro
`define_id!` gera cada um. Macros em Rust operam sobre a sintaxe e são expandidos em tempo
de compilação.

**`const fn`** (`ToolName::from_static`): uma função que pode rodar *durante a compilação*.
Em `const WEATHER: ToolName = ToolName::from_static("get weather");` o espaço no nome faz o
`assert!` falhar na compilação, não em produção. O teste `compile_fail` na documentação
prova isso.

**`Cow<'static, str>`** ("clone on write"): guarda ou uma referência a um texto fixo do
programa (`Borrowed`, sem alocar) ou uma `String` própria (`Owned`). Usamos para o nome de
tool poder vir de um literal em `const` ou de dados em runtime.

## 3. Enums e `match` exaustivo (`message.rs`, `run.rs`)

Enums em Rust são **tipos soma**: cada variante pode carregar dados diferentes.

```rust
pub enum ContentPart {
    Text { text: String },
    ToolCall { call_id: ToolCallId, name: ToolName, arguments: Value },
    ...
}
```

`match` sobre um enum precisa cobrir todas as variantes. Em `RunStatus::can_transition_to`,
se alguém adicionar um status novo e esquecer de decidir suas transições, o código não
compila. É por isso que a regra é "conjunto fechado vira enum, nunca `String`".

`#[non_exhaustive]` em enums públicos que vão crescer (`ContentPart`) obriga quem usa o
crate a ter um braço `_ =>`, então adicionar variante não quebra ninguém. Os enums que
vão crescer e trafegam pela rede também têm uma variante reserva com
`#[serde(other)]` (`Unknown`): um cliente antigo que recebe um valor novo lê `Unknown`
em vez de falhar.

`#[serde(tag = "type", rename_all = "snake_case")]` define o formato JSON:
`{"type": "tool_call", "call_id": "c1", ...}`. Esse formato é neutro de linguagem (Go e
TypeScript leem igual), ao contrário do formato padrão do Serde.

**Máquina de estados**: os campos `status` e `error` de `Run` são privados. Fora do
módulo, só dá para ler (`run.status()`) e mudar por `Run::transition` ou `Run::fail`, que
recusam transições ilegais sem alterar nada. A leitura de JSON (`Deserialize`, escrito à
mão aqui) também recusa registros incoerentes, como um `error` sem status `failed`.

## 4. Erros como valores (`error.rs`)

Rust não tem exceções. Funções que podem falhar devolvem `Result<T, E>`: ou `Ok(valor)` ou
`Err(erro)`.

- `pub type Result<T, E = Error> = std::result::Result<T, E>;` é um **alias** para não repetir o
  tipo do erro em todo lugar.
- O operador **`?`** devolve o erro para quem chamou, cedo: `let id = ThreadId::try_from(s)?;`
- `thiserror` gera a implementação de `std::error::Error` e `Display` a partir de atributos.
- `ErrorCode` é estável e vai para o fio (HTTP). O texto da mensagem não é estável.
- `impl From<serde_json::Error> for Error` permite usar `?` em código que chama Serde: o
  erro é convertido automaticamente.
- `Option<T>` (`Some(v)` ou `None`) representa ausência. Por isso `get_thread` devolve
  `Result<Option<Thread>>`: falha de banco é `Err`, "não existe" é `Ok(None)`.

## 5. Traits (`connector/`, `tool.rs`)

Um **trait** é um contrato de comportamento, parecido com uma interface.

- **`dyn Trait`**: permite guardar implementações diferentes atrás do mesmo tipo
  (`Arc<dyn Store>`), escolhidas em runtime. É o que torna os conectores plugáveis.
- **`Send + Sync`**: marcadores que dizem que o tipo pode ir para outra thread (`Send`) e ser
  usado por várias ao mesmo tempo (`Sync`). Exigimos nos traits porque o servidor usa
  Tokio com várias threads.
- **`#[async_trait]`**: Rust aceita `async fn` em traits desde a 1.75, mas esses traits ainda
  não funcionam com `dyn`. O macro `async_trait` resolve isso hoje (RFC 0002, regra 11).
- **Supertrait + blanket impl**: `pub trait Store: ThreadStore + RunStore {}` e
  `impl<T: ThreadStore + RunStore> Store for T {}`. Qualquer tipo que implemente as duas
  partes vira `Store` automaticamente.
- **Extension trait** (`CacheExt`): métodos tipados (`get_json`) implementados uma vez para
  todo `Cache`. O backend só escreve os 3 métodos de bytes.
- **Tipos e constantes associados** (`TypedTool`): `type Input; const NAME: ToolName;`.
  Cada tool define seus tipos, e `impl<T: TypedTool> Tool for T` transforma qualquer
  tool tipada em `Tool` dinâmica, gerando o JSON Schema a partir do tipo com `schemars`.
- **Genéricos e `impl Trait`**: `fn run_all<S: Store, F: Fn() -> S>(make: F)` recebe uma
  função que cria stores novos. O compilador gera código específico para cada tipo
  (custo zero em runtime).

## 6. Concorrência e memória (`memory.rs`)

- `Mutex<T>` protege dados compartilhados entre threads. `lock()` devolve um *guard*; o lock
  é liberado quando o guard sai de escopo (fim do bloco). Não há `unlock()` manual.
- **Poisoning**: se uma thread entra em pânico segurando o lock, o mutex fica "envenenado".
  Nossa função `lock` transforma isso em `Error` em vez de propagar o pânico.
- **Lifetimes** (`'_`, `'static`): dizem ao compilador por quanto tempo uma referência é
  válida. `MutexGuard<'_, T>` não pode viver mais que o `Mutex` de onde veio.
  `BoxStream<'static, ...>` é um stream que não pega nada emprestado e pode ir para outra
  task.

## 7. Testes e documentação

- `#[cfg(test)] mod tests` no fim de cada arquivo: testes de unidade, compilados só em
  `cargo test`.
- Exemplos em `///` com blocos de código são **doctests**: rodam em `cargo test`. Se a API
  muda, a documentação quebra o build. `compile_fail` testa que algo *não* compila.
- `crates/krusta-testkit/tests/memory.rs`: os backends em memória passam pelas suítes de
  conformidade. Um backend Postgres vai chamar as mesmas funções.

## 8. Cadeia de qualidade

`cargo xtask quality --json` roda tudo e devolve JSON. **xtask** é um padrão do ecossistema:
automação escrita em Rust dentro do próprio repositório, chamada por um alias em
`.cargo/config.toml`.

| Check | O que faz |
|---|---|
| `fmt` | `rustfmt`: formatação única, sem discussão de estilo |
| `clippy` | lints, incluindo `pedantic` selecionado e "sem `unwrap`/`panic`" |
| `test` | testes de unidade, integração e doctests |
| `doc` | `rustdoc` sem avisos (links quebrados, itens sem doc) |
| `schema` | `spec/schemas/` bate com os tipos Rust |
| `deny` | licenças, vulnerabilidades (RustSec), crates proibidos, só crates.io |
| `machete` | dependências declaradas e não usadas |

## 9. Contratos neutros de linguagem (`spec/`)

Os tipos Rust são a fonte da verdade. `cargo xtask schema` gera JSON Schema de cada tipo que
trafega pela rede, e `spec/openapi/v1.yaml` descreve a API HTTP. Um SDK em Go (ou o cliente
TypeScript) é gerado a partir desses arquivos, sem ler código Rust. Detalhes na RFC 0001.
