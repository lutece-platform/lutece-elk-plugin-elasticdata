/*
 * Copyright (c) 2002-2021, City of Paris
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 *  1. Redistributions of source code must retain the above copyright notice
 *     and the following disclaimer.
 *
 *  2. Redistributions in binary form must reproduce the above copyright notice
 *     and the following disclaimer in the documentation and/or other materials
 *     provided with the distribution.
 *
 *  3. Neither the name of 'Mairie de Paris' nor 'Lutece' nor the names of its
 *     contributors may be used to endorse or promote products derived from
 *     this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDERS OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 * License 1.0
 */
package fr.paris.lutece.plugins.elasticdata.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import fr.paris.lutece.plugins.elasticdata.business.mock.MockDataSource;
import fr.paris.lutece.plugins.libraryelastic.util.Elastic;
import fr.paris.lutece.plugins.libraryelastic.util.ElasticClientException;
import fr.paris.lutece.test.LuteceTestCase;
import org.junit.jupiter.api.Test;

/**
 * DataSourceServiceTest
 */
public class DataSourceServiceTest extends LuteceTestCase
{

    /**
     * Test of insertData method, of class DataSourceService.
     * 
     * @throws java.lang.Exception
     */
    @Test
    void testInsertData( ) throws Exception
    {
        /*
         * MockDataSource ds = new MockDataSource( ); ds.setName( "Mock Data Source" ); ds.setTargetIndexName( "mockdatasource" ); ds.setBatchSize( 4 ); //
         * actions will posted 4 + 4 + 1 DataSourceService.processFullIndexing( ds, true );
         */
    }

    /**
     * Test of insertData method, of class DataSourceService.
     * 
     * @throws java.lang.Exception
     */
    @Test
    void testInsertDataAllDatasources( ) throws Exception
    {
        // DataSourceService.insertDataAllDatasources( true );
    }

    /** Notes the calls that change the index, and gives the identifiers of two sites */
    private static class RecordingElastic extends Elastic
    {
        private final List<String> _listCalls = new ArrayList<>( );
        private final List<String> _listIds;
        private boolean _bExists;
        private boolean _bMappingsRefused;
        private boolean _bCreatedByAnotherSite;
        private boolean _bReadingFails;

        RecordingElastic( boolean bExists, List<String> listIds )
        {
            super( "http://localhost:1" );
            _bExists = bExists;
            _listIds = listIds;
        }

        @Override
        public boolean isExists( String strIndex )
        {
            return _bExists;
        }

        @Override
        public String deleteIndex( String strIndex )
        {
            _listCalls.add( "deleteIndex" );
            return "";
        }

        @Override
        public String createMappings( String strIndex, String strJsonMappings ) throws ElasticClientException
        {
            _listCalls.add( "createMappings" );
            if ( _bCreatedByAnotherSite )
            {
                _bExists = true;
                throw new ElasticClientException( "exists", null );
            }
            return "";
        }

        @Override
        public void updateMappings( String strIndex, String strJsonMappings ) throws ElasticClientException
        {
            _listCalls.add( "updateMappings" );
            if ( _bMappingsRefused )
            {
                throw new ElasticClientException( "refused", null );
            }
        }

        @Override
        public boolean scanIds( String strIndex, String strQuery, IdPredicate predicate ) throws ElasticClientException
        {
            for ( String strId : _listIds )
            {
                predicate.test( strId );
            }
            if ( _bReadingFails )
            {
                throw new ElasticClientException( "not complete", null );
            }
            return true;
        }

        @Override
        public String deleteByQuery( String strIndex, String strQuery )
        {
            _listCalls.add( strQuery );
            return "";
        }
    }

    private static MockDataSource dataSource( )
    {
        MockDataSource dataSource = new MockDataSource( );
        dataSource.setId( "mock" );
        dataSource.setTargetIndexName( "mockdatasource" );
        return dataSource;
    }

    /**
     * The index of one site is deleted and created again
     *
     * @throws ElasticClientException
     *             if the reset fails
     */
    @Test
    void testResetOfTheIndexOfOneSite( ) throws ElasticClientException
    {
        RecordingElastic elastic = new RecordingElastic( true, List.of( ) );
        DataSourceService.resetIndex( elastic, dataSource( ), false );
        assertEquals( List.of( "deleteIndex", "createMappings" ), elastic._listCalls );
    }

    /**
     * Only the documents of this site and of this data source are deleted from a shared index, even if the mappings are refused
     *
     * @throws ElasticClientException
     *             if the reset fails
     */
    @Test
    void testResetOfASharedIndex( ) throws ElasticClientException
    {
        String strMine = DataSourceService.getIdDocument( "mock", "1" );
        RecordingElastic elastic = new RecordingElastic( true, List.of( strMine, "other-" + strMine, DataSourceService.getIdDocument( "mock2", "1" ) ) );
        elastic._bMappingsRefused = true;

        DataSourceService.resetIndex( elastic, dataSource( ), true );

        assertEquals( 2, elastic._listCalls.size( ), elastic._listCalls.toString( ) );
        assertTrue( elastic._listCalls.get( 0 ).contains( "[\"" + strMine + "\"]" ), elastic._listCalls.get( 0 ) );
        assertEquals( "updateMappings", elastic._listCalls.get( 1 ) );
    }

    /**
     * The documents are deleted by groups that Elasticsearch accepts
     *
     * @throws ElasticClientException
     *             if the reset fails
     */
    @Test
    void testASharedIndexIsEmptiedByGroups( ) throws ElasticClientException
    {
        List<String> listIds = IntStream.rangeClosed( 0, DataSourceIncrementalService.MAX_DELETE_TERMS )
                .mapToObj( n -> DataSourceService.getIdDocument( "mock", String.valueOf( n ) ) ).toList( );
        RecordingElastic elastic = new RecordingElastic( true, listIds );

        DataSourceService.resetIndex( elastic, dataSource( ), true );

        assertEquals( 3, elastic._listCalls.size( ) );
        assertTrue( elastic._listCalls.get( 1 ).contains( "[\"" + listIds.get( listIds.size( ) - 1 ) + "\"]" ) );
    }

    /**
     * A shared index that does not exist yet is created
     *
     * @throws ElasticClientException
     *             if the reset fails
     */
    @Test
    void testASharedIndexIsCreated( ) throws ElasticClientException
    {
        RecordingElastic elastic = new RecordingElastic( false, List.of( ) );
        DataSourceService.resetIndex( elastic, dataSource( ), true );
        assertEquals( List.of( "createMappings" ), elastic._listCalls );
    }

    /**
     * Two sites start together: the index created meanwhile by the other one is used
     *
     * @throws ElasticClientException
     *             if the reset fails
     */
    @Test
    void testASharedIndexIsCreatedByAnotherSite( ) throws ElasticClientException
    {
        RecordingElastic elastic = new RecordingElastic( false, List.of( ) );
        elastic._bCreatedByAnotherSite = true;
        DataSourceService.resetIndex( elastic, dataSource( ), true );
        assertEquals( List.of( "createMappings", "updateMappings" ), elastic._listCalls );
    }

    /** The indexing does not go on when the documents of the site cannot all be read */
    @Test
    void testAReadingNotCompleteStopsTheReset( )
    {
        RecordingElastic elastic = new RecordingElastic( true, List.of( ) );
        elastic._bReadingFails = true;
        assertThrows( ElasticClientException.class, ( ) -> DataSourceService.resetIndex( elastic, dataSource( ), true ) );
        assertTrue( elastic._listCalls.isEmpty( ) );
    }
}
