const express = require('express');
const app = express();
const logger = require('./middleware/logger');
const auth = require('./middleware/auth');
const stocksRoute = require('./routes/stocks');

app.use(express.json());
app.use(logger);
app.use('/stocks', auth, stocksRoute);

const port = process.env.PORT || 3000;
app.listen(port, () => console.log(`Server listening on port ${port}`));