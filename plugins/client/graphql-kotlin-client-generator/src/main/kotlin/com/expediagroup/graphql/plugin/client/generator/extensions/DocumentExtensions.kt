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
import com.expediagroup.graphql.plugin.client.generator.exceptions.InvalidFragmentException
import graphql.Directives
import graphql.language.DirectivesContainer
import graphql.language.Document
import graphql.language.Field
import graphql.language.FragmentDefinition
import graphql.language.FragmentSpread
import graphql.language.InlineFragment
import graphql.language.Selection
import graphql.language.SelectionSet

internal fun Document.findFragmentDefinition(context: GraphQLClientGeneratorContext, targetFragment: String, targetType: String): FragmentDefinition =
    this.getDefinitionsOfType(FragmentDefinition::class.java)
        .find { it.name == targetFragment && context.graphQLSchema.getType(checkNotNull(checkNotNull(it.typeCondition).name)).isPresent }
        ?: throw InvalidFragmentException(context.operationName, targetFragment, targetType)

internal fun DirectivesContainer<*>.isConditional(): Boolean =
    hasDirective(Directives.SkipDirective.name) || hasDirective(Directives.IncludeDirective.name)

/**
 * Deferred fields keep their schema types in the complete response. Expand fragments on the
 * current type together so overlapping selections produce a single constructor parameter.
 */
internal fun SelectionSet.expandDeferredFragments(context: GraphQLClientGeneratorContext, typeName: String): SelectionSet {
    if (selections.none { it is DirectivesContainer<*> && it.hasDirective(Directives.DeferDirective.name) }) return this

    fun expand(selection: Selection<*>): List<Selection<*>> {
        require(selection is Field || selection !is DirectivesContainer<*> || !selection.isConditional()) {
            "Cannot combine conditional fragments with @defer in ${context.operationName}"
        }
        val nested = when (selection) {
            is InlineFragment -> selection.selectionSet.takeIf { (selection.typeCondition?.name ?: typeName) == typeName }
            is FragmentSpread -> context.queryDocument.findFragmentDefinition(context, selection.name, typeName)
                .takeIf { it.typeCondition.name == typeName }?.selectionSet
            else -> null
        }
        return nested?.selections?.flatMap(::expand) ?: listOf(selection)
    }

    return SelectionSet(selections.flatMap(::expand).mergeFields())
}

private fun List<Selection<*>>.mergeFields(): List<Selection<*>> {
    val fields = filterIsInstance<Field>().groupBy { it.resultKey }.values.map { group ->
        val first = group.first()
        if (group.size == 1) return@map first
        require(group.none { it.isConditional() }) {
            "Cannot merge conditional and deferred selections of ${first.resultKey}"
        }
        if (first.selectionSet == null) return@map first
        val children = group.flatMap { checkNotNull(it.selectionSet).selections }
        first.transform { it.selectionSet(SelectionSet(children.mergeFields())) }
    }
    return fields + filterNot { it is Field }
}
