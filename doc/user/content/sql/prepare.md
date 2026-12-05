---
title: "PREPARE"
description: "`PREPARE` creates a prepared statement."
menu:
  main:
    parent: commands
---

`PREPARE` creates a prepared statement by parsing the initial `SELECT`, `INSERT`, `UPDATE`, or `DELETE` statement. A subsequent [`EXECUTE`] statement then plans and executes the statement.

## Syntax

```mzsql
PREPARE <name> [ ( <type> [, ...] ) ] AS <statement>;
```

Syntax element | Description
---------------|------------
`<name>` | A name for this particular prepared statement that you can later use to execute or deallocate a statement. The name must be unique within a session.
`<type>` | Optional. The [data type](../types/) of a parameter. The first type is the type of `$1`, the second the type of `$2`, and so on. Use `unknown` to have the type of a parameter inferred.
`<statement>`  |  Any `SELECT`, `INSERT`, `UPDATE`, `DELETE`, or `FETCH` statement.

## Details

Prepared statements can take parameters: values that are substituted into the statement when it is executed. To refer to the parameters in the prepared statement itself, use `$1`, `$2`, etc.

You can declare the data type of each parameter in the list after the name. A parameter whose type is not declared, because the list is shorter or because its type is `unknown`, gets the type inferred from the context in which the parameter is first referenced. If the list declares more parameters than the statement refers to, [`EXECUTE`] still requires a value for each declared parameter. As in PostgreSQL, type modifiers are ignored: a parameter declared as `numeric(10, 2)` has the type `numeric`.

Prepared statements only last for the duration of the current database session. You can also delete them during a session with the [`DEALLOCATE`] command.

## Examples

### Create a prepared statement

```mzsql
PREPARE a AS SELECT 1 + $1;
```

### Create a prepared statement with declared parameter types

```mzsql
PREPARE b (bigint, text) AS SELECT $1 + 1, upper($2);
```

### Execute a prepared statement

```mzsql
EXECUTE a(2);
```

### Deallocate a prepared statement

```mzsql
DEALLOCATE a;
```

## Related pages

- [`DEALLOCATE`]
- [`EXECUTE`]
- [`EXPLAIN PLAN`]

[`DEALLOCATE`]:../deallocate
[`EXECUTE`]:../execute
[`EXPLAIN PLAN`]:../explain-plan
