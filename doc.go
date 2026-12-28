// Package velakite sends Velakite Analytics events from Go servers with a
// secret key: purchases, signups and webhooks that must never be lost.
//
// Events wait in memory and go in batches: when FlushAt of them wait, every
// FlushInterval, and on Flush or Shutdown. Failed requests are tried again
// with backoff; every event keeps its id, so a retry is stored once.
//
//	client, err := velakite.New(velakite.Options{
//		SecretKey: os.Getenv("VELAKITE_SECRET_KEY"),
//		Project:   "prj_…",
//	})
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer client.Shutdown(context.Background())
//
//	client.Track(velakite.Event{Name: "Purchase", UserID: "u_123",
//		Props: velakite.Props{"revenue": 49, "currency": "USD"}})
package velakite
