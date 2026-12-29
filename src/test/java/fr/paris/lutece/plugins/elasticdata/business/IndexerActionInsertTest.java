/*
 * Copyright (c) 2002-2026, City of Paris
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
package fr.paris.lutece.plugins.elasticdata.business;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;

import fr.paris.lutece.plugins.elasticdata.service.DataSourceIncrementalService;
import fr.paris.lutece.portal.service.util.AppException;
import fr.paris.lutece.test.LuteceTestCase;

/**
 * The queue of the incremental indexing: an action queued at the same time by another thread or another instance is expected, any other error is not
 */
public class IndexerActionInsertTest extends LuteceTestCase
{
    private static final String DATA_SOURCE = "IndexerActionInsertTest";
    private static final List<String> LOGGERS = List.of( AppException.class.getName( ), DataSourceIncrementalService.class.getName( ) );

    private static IndexerAction action( String strIdResource )
    {
        IndexerAction action = new IndexerAction( );
        action.setIdResource( strIdResource );
        action.setIdDataSource( DATA_SOURCE );
        action.setIdTask( IndexerAction.TASK_MODIFY );
        return action;
    }

    @Test
    public void testDuplicateIsNotLoggedAsAnError( )
    {
        String strIdResource = UUID.randomUUID( ).toString( );
        IndexerAction first = action( strIdResource );
        ErrorAppender appender = new ErrorAppender( );
        try
        {
            assertTrue( IndexerActionHome.createIfAbsent( first ) );
            assertEquals( IndexerActionHome.findByIdResource( strIdResource, DATA_SOURCE ).getId( ), first.getId( ), "the generated key is read" );

            assertFalse( IndexerActionHome.createIfAbsent( action( strIdResource ) ) );
            assertTrue( appender._listErrors.isEmpty( ), "no error for an expected duplicate: " + appender._listErrors );
            assertEquals( first.getId( ), IndexerActionHome.findByIdResource( strIdResource, DATA_SOURCE ).getId( ), "the queued action is kept" );

            assertThrows( AppException.class, ( ) -> IndexerActionHome.create( action( strIdResource ) ) );
            assertFalse( appender._listErrors.isEmpty( ), "a creation that does not expect a duplicate still logs it" );
        }
        finally
        {
            appender.close( );
            IndexerActionHome.removeByIdResourceList( List.of( strIdResource ), DATA_SOURCE );
        }
    }

    @Test
    public void testAnotherErrorIsThrown( )
    {
        IndexerAction action = action( "x".repeat( 5000 ) );

        assertThrows( AppException.class, ( ) -> IndexerActionHome.createIfAbsent( action ), "longer than the column" );
    }

    @Test
    public void testChangeThatCannotBeQueuedIsLogged( )
    {
        ErrorAppender appender = new ErrorAppender( );
        try
        {
            // refused by a constraint that is not the unique key: no action exists for this resource
            DataSourceIncrementalService.addTask( DATA_SOURCE, null, IndexerAction.TASK_MODIFY );
            assertEquals( 1, appender._listErrors.stream( ).filter( line -> line.contains( "is not queued" ) ).count( ), "" + appender._listErrors );
        }
        finally
        {
            appender.close( );
        }
    }

    /** Keeps the errors written in the logs */
    private static final class ErrorAppender extends AbstractAppender
    {
        private final List<String> _listErrors = new CopyOnWriteArrayList<>( );
        private final Logger _root = (Logger) LogManager.getRootLogger( );

        ErrorAppender( )
        {
            super( DATA_SOURCE, null, null, true, Property.EMPTY_ARRAY );
            start( );
            _root.addAppender( this );
        }

        @Override
        public void append( LogEvent event )
        {
            if ( event.getLevel( ).isMoreSpecificThan( Level.ERROR ) && LOGGERS.contains( event.getLoggerName( ) ) )
            {
                _listErrors.add( event.getMessage( ).getFormattedMessage( ) );
            }
        }

        void close( )
        {
            _root.removeAppender( this );
            stop( );
        }
    }
}
