import { equal, match, ok } from 'node:assert/strict'
import { relative } from 'node:path'
import { test } from 'node:test'
import ts from 'typescript'

/**
 * Check the names and descriptions on the current call, including partially applied factories.
 * @param name - Export being checked.
 * @param tags - Documentation for one kind of parameter.
 * @param parameters - Parameter symbols from the call signature.
 */
function checkParameters(name, tags, parameters) {
  equal(tags.length, parameters.length, name + ' needs one tag per parameter')
  parameters.forEach((parameter, index) => {
    const tag = tags[index]
    match(tag, /^\S+ - \S/, name + ' needs a parameter name and description')
    // TypeScript assigns a synthetic name such as __0 to a destructured argument.
    if (!/^__\d+$/.test(parameter.name)) equal(tag.split(' ')[0], parameter.name, name)
  })
}

test('exported functions retain TSDoc and type-safe examples in the public declarations', t => {
  const config = ts.readConfigFile('tsconfig.json', ts.sys.readFile)
  const project = ts.parseJsonConfigFileContent(config.config, ts.sys, process.cwd(), {}, 'tsconfig.json')
  const options = { ...project.options, noEmit: true, rootDir: process.cwd(), skipLibCheck: true }
  const files = project.fileNames.flatMap(file => ts.getOutputFileNames(project, file, !ts.sys.useCaseSensitiveFileNames))
    .filter(file => file.endsWith('.d.ts'))
  const program = ts.createProgram(files, options)
  const checker = program.getTypeChecker()
  const imports = ["import { interval, of, takeUntil, timer } from 'rxjs'"]
  const blocks = []

  for (const file of files) {
    const source = program.getSourceFile(file)
    ok(source, 'Missing declaration file ' + file)
    const names = []
    for (const symbol of checker.getExportsOfModule(checker.getSymbolAtLocation(source))) {
      if (!symbol.valueDeclaration) continue
      const [signature] = checker.getTypeOfSymbolAtLocation(symbol, symbol.valueDeclaration).getCallSignatures()
      if (!signature) continue
      const name = symbol.name
      names.push(name)
      ok(ts.displayPartsToString(symbol.getDocumentationComment(checker)).trim(), name + ' needs a summary')
      const tags = Object.groupBy(symbol.getJsDocTags(checker), tag => tag.name)
      /**
       * Read the text of all tags of one kind, in declaration order.
       * @param kind - TSDoc tag name without its prefix.
       * @returns The text of each matching tag.
       */
      const texts = kind => (tags[kind] ?? []).map(tag => ts.displayPartsToString(tag.text).trim())
      checkParameters(name, texts('param'), signature.getParameters())
      checkParameters(name, texts('typeParam'), signature.getTypeParameters()?.map(type => type.symbol) ?? [])
      ok(texts('returns')[0], name + ' needs @returns')
      ok(tags.example, name + ' needs @example')
      for (const example of texts('example')) {
        const code = /```ts\r?\n([\s\S]+?)\r?\n```/.exec(example)?.[1]
        ok(code?.split(/[^\w$]+/).includes(name), name + ' needs an example using it in a ts block')
        blocks.push('// ' + name + '\n{\n' + code + '\n}')
      }
    }
    if (names.length) {
      const module = './' + relative(process.cwd(), file).replaceAll('\\', '/').replace(/\.d\.ts$/, '.js')
      imports.push("import { " + names.join(', ') + " } from '" + module + "'")
    }
  }

  // Type-check the extracted snippets in isolation without executing user code or writing files.
  ok(blocks.length, 'No documented examples found')
  const entry = 'tsdoc-examples.ts'
  const source = ts.createSourceFile(entry, [...imports, ...blocks].join('\n'), options.target, true)
  const host = ts.createCompilerHost(options)
  const read = host.getSourceFile
  /**
   * Load the combined examples from memory and resolve all real files normally.
   * @param file - Requested TypeScript file.
   * @param args - Remaining compiler host arguments.
   * @returns The requested source file if available.
   */
  host.getSourceFile = (file, ...args) => file === entry ? source : read(file, ...args)
  const examples = ts.createProgram([entry], options, host)
  const errors = ts.getPreEmitDiagnostics(examples)
  equal(errors.length, 0, ts.formatDiagnosticsWithColorAndContext(errors, host))
  t.diagnostic('Checked ' + blocks.length + ' TSDoc examples')
})
