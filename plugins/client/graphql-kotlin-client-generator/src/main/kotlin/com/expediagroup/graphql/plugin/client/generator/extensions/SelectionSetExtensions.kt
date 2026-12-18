/*
 * Copyright 2026 Expedia, Inc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.expediagroup.graphql.plugin.client.generator.extensions

import com.expediagroup.graphql.plugin.client.generator.GraphQLClientGeneratorContext
import com.expediagroup.graphql.plugin.client.generator.exceptions.InvalidSelectionSetException
import graphql.Directives
import graphql.language.Directive
import graphql.language.DirectivesContainer
import graphql.language.Field
import graphql.language.FragmentSpread
import graphql.language.ImplementingTypeDefinition
import graphql.language.InlineFragment
import graphql.language.Node
import graphql.language.ObjectTypeDefinition
import graphql.language.Selection
import graphql.language.SelectionSet
import graphql.language.TypeDefinition
import graphql.language.TypeName

/**
 * Merge deferred selections for the complete response model without modifying the query sent to the server.
 */
internal fun SelectionSet.expandDeferredFragments(context: GraphQLClientGeneratorContext, root: ObjectTypeDefinition): SelectionSet =
    if (context.queryDocument.containsDefer()) selections.mergeSelections(context, root) else this

private fun Node<*>.containsDefer(): Boolean = (this is Directive && name == Directives.DeferDirective.name) || children.any { it.containsDefer() }

private fun DirectivesContainer<*>.isConditional(): Boolean =
    hasDirective(Directives.SkipDirective.name) || hasDirective(Directives.IncludeDirective.name)

private fun List<Selection<*>>.mergeSelections(context: GraphQLClientGeneratorContext, type: TypeDefinition<*>): SelectionSet {
    val fields = mutableListOf<Field>()
    val implementations = mutableMapOf<String, MutableList<Selection<*>>>()
    val visitedFragments = mutableSetOf<String>()

    fun collect(selection: Selection<*>) {
        if (selection is Field) {
            fields.add(selection)
            return
        }
        require(selection !is DirectivesContainer<*> || !selection.isConditional()) {
            "Cannot combine conditional fragments with @defer in ${context.operationName}"
        }
        val (condition, children) = when (selection) {
            is InlineFragment -> selection.typeCondition to selection.selectionSet
            is FragmentSpread -> {
                if (!visitedFragments.add(selection.name)) return
                val fragment = context.queryDocument.findFragmentDefinition(context, selection.name, type.name)
                fragment.typeCondition to fragment.selectionSet
            }
            else -> return
        }
        if (condition == null || condition.name == type.name || context.graphQLSchema.isPossibleType(condition, TypeName(type.name))) {
            children.selections.forEach(::collect)
        } else {
            implementations.getOrPut(checkNotNull(condition.name)) { mutableListOf() }.addAll(children.selections)
        }
    }
    forEach(::collect)

    // Each response name produces a single constructor parameter, even when patches add nested fields.
    val merged = fields.groupBy { it.resultKey }.values.map { group ->
        val first = group.first()
        require(group.size == 1 || group.none { it.isConditional() }) {
            "Cannot merge conditional and deferred selections of ${first.resultKey}"
        }
        if (first.selectionSet == null) return@map first
        val definition = (type as? ImplementingTypeDefinition<*>)?.fieldDefinitions?.find { it.name == first.name }
        val childType = definition?.let { context.graphQLSchema.getTypeOrNull(it.type) }
            ?: throw InvalidSelectionSetException(context.operationName, first.name, type.name)
        val children = group.flatMap { checkNotNull(it.selectionSet).selections }
        first.transform { it.selectionSet(children.mergeSelections(context, childType)) }
    }
    if (implementations.isEmpty()) return SelectionSet(merged)

    // An implementation cannot override a common property with a different generated object type.
    val commonObjects = merged.filter { it.selectionSet != null }.map { it.resultKey }.toSet()
    val fragments = implementations.map { (name, selections) ->
        val implementation = requireNotNull(context.graphQLSchema.getTypeOrNull(name, ObjectTypeDefinition::class.java)) {
            "Use a concrete type for deferred selections on ${type.name}"
        }
        val selectionSet = selections.mergeSelections(context, implementation)
        require(selectionSet.getSelectionsOfType(Field::class.java).none { it.resultKey in commonObjects }) {
            "Cannot split an object selection between ${type.name} and $name in ${context.operationName}"
        }
        InlineFragment(TypeName(name), selectionSet)
    }
    return SelectionSet(merged + fragments)
}
