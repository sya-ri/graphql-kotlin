/*
 * Copyright 2021 Expedia, Inc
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

package com.expediagroup.graphql.plugin.client.generator.types

import com.expediagroup.graphql.client.Generated
import com.expediagroup.graphql.plugin.client.generator.GraphQLClientGeneratorContext
import com.expediagroup.graphql.plugin.client.generator.GraphQLSerializer
import com.expediagroup.graphql.plugin.client.generator.exceptions.InvalidSelectionSetException
import com.expediagroup.graphql.plugin.client.generator.extensions.findFragmentDefinition
import com.squareup.kotlinpoet.ClassName
import com.squareup.kotlinpoet.FunSpec
import com.squareup.kotlinpoet.KModifier
import com.squareup.kotlinpoet.MemberName.Companion.member
import com.squareup.kotlinpoet.ParameterSpec
import com.squareup.kotlinpoet.TypeSpec
import graphql.Directives.IncludeDirective
import graphql.Directives.SkipDirective
import graphql.language.DirectivesContainer
import graphql.language.Field
import graphql.language.FragmentSpread
import graphql.language.InlineFragment
import graphql.language.ObjectTypeDefinition
import graphql.language.SelectionSet
import kotlinx.serialization.Serializable

/**
 * Generate [TypeSpec] data class from the GraphQL object definition based on the selection set.
 */
internal fun generateGraphQLObjectTypeSpec(
    context: GraphQLClientGeneratorContext,
    objectDefinition: ObjectTypeDefinition,
    selectionSet: SelectionSet?,
    objectNameOverride: String? = null
): TypeSpec {
    if (selectionSet == null || selectionSet.selections.isEmpty()) {
        throw InvalidSelectionSetException(context.operationName, objectDefinition.name, "object")
    }

    val expanded = selectionSet.expandInlineFragments(context, objectDefinition.name)
    val typeName = objectNameOverride ?: objectDefinition.name
    val objectTypeSpecBuilder = TypeSpec.classBuilder(typeName)
        .addModifiers(KModifier.DATA)
        .addAnnotation(Generated::class)
    objectDefinition.description?.content?.let { kdoc ->
        objectTypeSpecBuilder.addKdoc("%L", kdoc)
    }

    if (context.serializer == GraphQLSerializer.KOTLINX) {
        objectTypeSpecBuilder.addAnnotation(Serializable::class)
    }

    val constructorBuilder = FunSpec.constructorBuilder()
    generatePropertySpecs(
        context = context,
        objectName = objectDefinition.name,
        selectionSet = expanded,
        fieldDefinitions = objectDefinition.fieldDefinitions
    ).forEach { propertySpec ->
        objectTypeSpecBuilder.addProperty(propertySpec)

        val constructorParameter = ParameterSpec.builder(propertySpec.name, propertySpec.type)
        val className = propertySpec.type as? ClassName
        if (propertySpec.type.isNullable) {
            constructorParameter.defaultValue("null")
        } else if (className != null && context.enumClassToTypeSpecs.keys.contains(className)) {
            constructorParameter.defaultValue("%T.%N", className, className.member(UNKNOWN_VALUE))
        }
        constructorBuilder.addParameter(constructorParameter.build())
    }

    expanded.getSelectionsOfType(FragmentSpread::class.java)
        .forEach { fragment ->
            val fragmentDefinition = context.queryDocument
                .findFragmentDefinition(context, fragment.name, objectDefinition.name)
            generatePropertySpecs(
                context = context,
                objectName = objectDefinition.name,
                selectionSet = fragmentDefinition.selectionSet,
                fieldDefinitions = objectDefinition.fieldDefinitions
            ).forEach { propertySpec ->
                objectTypeSpecBuilder.addProperty(propertySpec)
                constructorBuilder.addParameter(propertySpec.name, propertySpec.type)
            }
        }

    objectTypeSpecBuilder.primaryConstructor(constructorBuilder.build())

    return objectTypeSpecBuilder.build()
}

private fun SelectionSet.expandInlineFragments(context: GraphQLClientGeneratorContext, objectName: String): SelectionSet {
    val fields = mutableListOf<Field>()
    val visitedFragments = mutableSetOf<String>()
    var hasInlineFragment = false
    var conditional = false

    fun collect(selectionSet: SelectionSet) {
        selectionSet.selections.forEach { selection ->
            if (selection !is Field && selection is DirectivesContainer<*>) {
                conditional = conditional || selection.hasConditionalDirective()
            }
            when (selection) {
                is Field -> fields.add(selection)
                is InlineFragment -> {
                    hasInlineFragment = true
                    collect(selection.selectionSet)
                }
                is FragmentSpread -> if (visitedFragments.add(selection.name)) {
                    collect(context.queryDocument.findFragmentDefinition(context, selection.name, objectName).selectionSet)
                }
            }
        }
    }
    collect(this)

    // Keep the constructor order and defaults of existing models when no expansion is needed.
    val groups = fields.groupBy { it.resultKey }
    if (!hasInlineFragment && groups.size == fields.size) return this
    require(!conditional) { "Cannot expand conditional fragments on $objectName in ${context.operationName}" }

    // Child fields are collected when their own object type is generated.
    val mergedFields = groups.values.map { group ->
        val field = group.first()
        if (group.size == 1 || field.selectionSet == null) {
            field
        } else {
            require(group.none { it.hasConditionalDirective() }) {
                "Cannot merge conditional selections of ${field.resultKey} in ${context.operationName}"
            }
            val children = group.flatMap { checkNotNull(it.selectionSet).selections }
            field.transform { it.selectionSet(SelectionSet(children)) }
        }
    }
    return SelectionSet(mergedFields)
}

internal fun DirectivesContainer<*>.hasConditionalDirective(): Boolean =
    hasDirective(SkipDirective.name) || hasDirective(IncludeDirective.name)
